package io.github.ykisana.olly.room;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.Ids;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.github.ykisana.olly.room.routing.RoomRouter;
import io.github.ykisana.olly.room.state.RoomSnapshot;
import io.github.ykisana.olly.room.state.RoomStateStore;
import io.github.ykisana.olly.session.SessionKind;
import io.github.ykisana.olly.voting.leaderboard.LeaderboardService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Authoritative core processor for rooms. Subscribes to {@link RoomRouter}, applies game
 * transitions serially per room, persists snapshots to {@link RoomStateStore}, awards points to the
 * session leaderboard and publishes update notifications over {@link PubSub}.
 *
 * <p>A transition that awards points is first stored as a {@link RoomEnvelope.PendingAward}, and
 * shown only once the leaderboard has the points. If that is interrupted, the room's next command
 * or tick finishes it.
 */
@ConditionalOnRole(Role.CORE)
@Component
class RoomEngine implements SmartLifecycle {
  private static final Logger logger = LoggerFactory.getLogger(RoomEngine.class);
  static final long TICK_INTERVAL_MS = 250;
  private static final Duration AWARD_RETRY_DELAY = Duration.ofSeconds(2);
  private static final int MAX_ATTEMPTS = 3;

  private final RoomRouter router;
  private final RoomStateStore stateStore;
  private final RoomGames games;
  private final LeaderboardService leaderboard;
  private final PubSub pubSub;
  private final RoomCommandTracker tracker;
  private final ApplicationEventPublisher events;
  private final TransactionTemplate transactions;
  private final JsonMapper json;
  private final Clock clock;
  private final Counter roomsOpened;
  private final Map<RoomCommand.Type, Counter> transitions;
  private final Counter rejectedInvalid;
  private final Counter rejectedUnauthorized;
  private final Counter rejectedNotFound;
  private final Set<UUID> ticking = ConcurrentHashMap.newKeySet();
  private RoomRouter.Subscription subscription;

  RoomEngine(
      RoomRouter router,
      RoomStateStore stateStore,
      RoomGames games,
      LeaderboardService leaderboard,
      PubSub pubSub,
      RoomCommandTracker tracker,
      ApplicationEventPublisher events,
      PlatformTransactionManager transactionManager,
      JsonMapper json,
      Clock clock,
      MeterRegistry meters) {
    this.router = router;
    this.stateStore = stateStore;
    this.games = games;
    this.leaderboard = leaderboard;
    this.pubSub = pubSub;
    this.tracker = tracker;
    this.events = events;
    // Points must stay saved whatever becomes of a caller's transaction, because the room does.
    this.transactions = new TransactionTemplate(transactionManager);
    this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    this.json = json;
    this.clock = clock;
    this.roomsOpened =
        Counter.builder("olly.rooms.opened").description("Rooms opened").register(meters);
    this.transitions = new EnumMap<>(RoomCommand.Type.class);
    for (RoomCommand.Type type : RoomCommand.Type.values()) {
      this.transitions.put(
          type,
          Counter.builder("olly.rooms.transitions")
              .description("Room state transitions persisted")
              .tag("type", type.name().toLowerCase())
              .register(meters));
    }
    this.rejectedInvalid = rejectedCounter(meters, "invalid");
    this.rejectedUnauthorized = rejectedCounter(meters, "unauthorized");
    this.rejectedNotFound = rejectedCounter(meters, "not_found");
  }

  private static Counter rejectedCounter(MeterRegistry meters, String reason) {
    return Counter.builder("olly.rooms.inputs.rejected")
        .description("Room inputs rejected")
        .tag("reason", reason)
        .register(meters);
  }

  @Override
  public synchronized void start() {
    subscription = router.subscribe(this::handleRaw);
  }

  @Override
  public synchronized void stop() {
    if (subscription != null) {
      subscription.close();
      subscription = null;
    }
  }

  @Override
  public synchronized boolean isRunning() {
    return subscription != null;
  }

  /** Stops after the web server, whose last requests may still need a room. */
  @Override
  public int getPhase() {
    return 0;
  }

  @Scheduled(fixedDelay = TICK_INTERVAL_MS)
  void tickDueRooms() {
    if (!isRunning()) {
      return;
    }
    Instant now = clock.instant();
    for (UUID roomId : stateStore.findDueRooms(now)) {
      if (ticking.add(roomId)) {
        Thread.startVirtualThread(() -> tick(roomId, now));
      }
    }
  }

  /** Runs on a thread of its own, so a room that can't be reached doesn't hold up the others. */
  private void tick(UUID roomId, Instant now) {
    try {
      router.route(roomId, json.writeValueAsBytes(RoomCommand.tick(Ids.newId(), now)));
    } catch (RuntimeException e) {
      logger.warn("Couldn't tick room {}; trying again soon", roomId, e);
    } finally {
      ticking.remove(roomId);
    }
  }

  /**
   * @throws DependencyUnavailableException if the room couldn't be read or saved, so that the
   *     router delivers the command again
   */
  private void handleRaw(UUID roomId, byte[] raw) {
    RoomCommand command = json.readValue(raw, RoomCommand.class);
    if (isExpired(command)) {
      logger.warn(
          "Dropping {} {} for room {}, whose caller stopped waiting at {}. If this keeps happening,"
              + " check that the instances' clocks agree.",
          command.type(),
          command.commandId(),
          roomId,
          command.expiresAt());
      return;
    }
    try {
      RoomCommandTracker.Outcome outcome = handle(roomId, command);
      if (outcome != null) {
        tracker.succeed(command.commandId(), command.replyTo(), outcome);
      }
    } catch (DependencyUnavailableException e) {
      throw e;
    } catch (RuntimeException e) {
      if (command.type() == RoomCommand.Type.INPUT) {
        recordRejectedInput(e);
      }
      tracker.fail(command.commandId(), command.replyTo(), e);
      if (command.type() == RoomCommand.Type.TICK || RoomCommandTracker.isUnexpected(e)) {
        logger.warn("{} {} failed for room {}", command.type(), command.commandId(), roomId, e);
      }
    }
  }

  private boolean isExpired(RoomCommand command) {
    return command.expiresAt() != null && clock.instant().isAfter(command.expiresAt());
  }

  /**
   * Handles the command again if another instance changed the room meanwhile. One that the other
   * instance has already handled then gets the room as it is now.
   */
  private RoomCommandTracker.Outcome handle(UUID roomId, RoomCommand command) {
    Long firstVersion = null;
    for (int attempt = 1; ; attempt++) {
      try {
        return switch (command.type()) {
          case OPEN -> handleOpen(roomId, command);
          case JOIN -> handleJoin(roomId, command);
          case INPUT -> handleInput(roomId, command, firstVersion);
          case TICK -> handleTick(roomId, command);
        };
      } catch (StaleRoomException e) {
        if (attempt == MAX_ATTEMPTS) {
          throw e;
        }
        if (firstVersion == null) {
          firstVersion = e.version;
        }
      }
    }
  }

  private void recordRejectedInput(RuntimeException error) {
    if (error instanceof InvalidRoomTokenException) {
      rejectedUnauthorized.increment();
    } else if (error instanceof RoomNotFoundException) {
      rejectedNotFound.increment();
    } else {
      rejectedInvalid.increment();
    }
  }

  @SuppressWarnings("unchecked")
  private <S> RoomCommandTracker.Outcome handleOpen(UUID roomId, RoomCommand command) {
    SessionKind kind = new SessionKind(command.sessionKind());
    RoomGame<S> game = (RoomGame<S>) games.require(kind);
    RoomSnapshot existing = stateStore.findBySessionId(command.sessionId()).orElse(null);
    if (existing != null) {
      if (!existing.roomId().equals(roomId)) {
        throw new RoomStateException(
            "Session " + command.sessionId() + " already has an active room.");
      }
      return outcome(read(existing), game, Viewer.host());
    }
    RoomTransition<S> transition = game.initialState(roomId, clock.instant());
    if (!transition.pointsAwarded().isEmpty()) {
      throw new IllegalStateException("A game can't award points before anyone has joined.");
    }
    RoomEnvelope envelope =
        RoomEnvelope.initial(command.hostTokenHash(), game.serialize(transition.state()));
    RoomSnapshot snapshot =
        new RoomSnapshot(
            roomId,
            command.sessionId(),
            command.tenantId(),
            kind,
            1L,
            json.writeValueAsBytes(envelope),
            transition.nextDeadline(),
            command.timestamp());
    save(snapshot, command);
    roomsOpened.increment();
    transitions.get(RoomCommand.Type.OPEN).increment();
    publishUpdate(snapshot);
    return outcome(new Room(snapshot, envelope), game, Viewer.host());
  }

  @SuppressWarnings("unchecked")
  private <S> RoomCommandTracker.Outcome handleJoin(UUID roomId, RoomCommand command) {
    Predicate<RoomEnvelope> joined =
        envelope -> envelope.participant(command.participantId()).isPresent();
    Room room = finishAwards(requireRoom(roomId, command.tenantId()), joined);
    RoomGame<S> game = (RoomGame<S>) games.require(room.snapshot().kind());
    Viewer player = Viewer.player(command.participantId());
    if (joined.test(room.envelope())) {
      return outcome(room, game, player);
    }

    Participant participant =
        new Participant(command.participantId(), command.displayName(), command.timestamp());
    RoomTransition<S> transition =
        game.onJoin(currentState(room, game), participant, clock.instant());
    if (!transition.pointsAwarded().isEmpty()) {
      throw new IllegalStateException("A game can't award points when someone joins.");
    }
    RoomEnvelope next =
        room.envelope()
            .withParticipant(participant, command.tokenHash(), game.serialize(transition.state()));
    return outcome(commit(room, next, transition, command), game, player);
  }

  /**
   * @param firstVersion the room's version when this input was first handled, or null if that's now
   */
  @SuppressWarnings("unchecked")
  private <S> RoomCommandTracker.Outcome handleInput(
      UUID roomId, RoomCommand command, Long firstVersion) {
    Predicate<RoomEnvelope> processed = envelope -> envelope.hasProcessedInput(command.inputId());
    Predicate<RoomEnvelope> waiting = envelope -> envelope.isWaitingFor(command.commandId());
    Room room = requireRoom(roomId, command.tenantId());
    Viewer actor = room.envelope().resolveActor(command.tokenHash());
    long since = firstVersion == null ? room.snapshot().version() : firstVersion;
    room = finishAwards(room, processed.or(waiting));
    RoomGame<S> game = (RoomGame<S>) games.require(room.snapshot().kind());
    if (waiting.test(room.envelope())) {
      return outcome(award(room), game, actor);
    }
    if (processed.test(room.envelope())) {
      return outcome(room, game, actor);
    }
    if (room.snapshot().version() - since >= RoomEnvelope.MAX_RECENT_INPUTS) {
      // Another instance may have processed it too long ago for the room to remember.
      throw new RoomStateException("This may already be done. Check the room before trying again.");
    }

    RoomInput input =
        new RoomInput(
            command.inputId(), actor, command.inputKind(), command.payload(), command.timestamp());
    RoomTransition<S> transition = game.onInput(currentState(room, game), input, clock.instant());
    RoomEnvelope next =
        room.envelope().withInput(command.inputId(), game.serialize(transition.state()));
    return outcome(commit(room, next, transition, command), game, actor);
  }

  @SuppressWarnings("unchecked")
  private <S> RoomCommandTracker.Outcome handleTick(UUID roomId, RoomCommand command) {
    RoomSnapshot stored = stateStore.find(roomId).orElse(null);
    if (stored == null || !isDue(stored, command)) {
      return null;
    }
    Room room = finishAwards(read(stored), _ -> false);
    if (!isDue(room.snapshot(), command)) {
      return null;
    }
    RoomGame<S> game = (RoomGame<S>) games.require(stored.kind());
    RoomTransition<S> transition = game.onTick(currentState(room, game), clock.instant());
    RoomEnvelope next = room.envelope().withGameState(game.serialize(transition.state()));
    RoomSnapshot saved = commit(room, next, transition, command).snapshot();
    return new RoomCommandTracker.Outcome(
        roomId, saved.sessionId(), saved.version(), saved.nextDeadline(), null);
  }

  private static boolean isDue(RoomSnapshot snapshot, RoomCommand tick) {
    return snapshot.nextDeadline() != null && !snapshot.nextDeadline().isAfter(tick.timestamp());
  }

  private Room requireRoom(UUID roomId, UUID tenantId) {
    return stateStore
        .find(roomId)
        .filter(snapshot -> snapshot.tenantId().equals(tenantId))
        .map(this::read)
        .orElseThrow(() -> new RoomNotFoundException(roomId));
  }

  private Room read(RoomSnapshot snapshot) {
    return new Room(snapshot, json.readValue(snapshot.state(), RoomEnvelope.class));
  }

  private static <S> S currentState(Room room, RoomGame<S> game) {
    return game.deserialize(room.envelope().gameState());
  }

  /** Saves the transition, once its points are on the leaderboard if it awards any. */
  private Room commit(
      Room current, RoomEnvelope next, RoomTransition<?> transition, RoomCommand command) {
    if (transition.pointsAwarded().isEmpty()) {
      Room saved = next(current, next, transition.nextDeadline(), command.timestamp());
      save(saved.snapshot(), command);
      transitions.get(command.type()).increment();
      publishUpdate(saved.snapshot());
      return saved;
    }
    RoomEnvelope pending =
        current
            .envelope()
            .withPendingAward(
                new RoomEnvelope.PendingAward(
                    Ids.newId(),
                    command.commandId(),
                    transition.pointsAwarded(),
                    next,
                    transition.nextDeadline(),
                    command.timestamp(),
                    current.snapshot().nextDeadline()));
    Room waiting = next(current, pending, nextAwardAttempt(), current.snapshot().updatedAt());
    save(waiting.snapshot(), command);
    transitions.get(command.type()).increment();
    return award(waiting);
  }

  /**
   * Finishes transitions that were interrupted before their points were on the leaderboard, until
   * the room has already handled the command or is free for it.
   */
  private Room finishAwards(Room room, Predicate<RoomEnvelope> handled) {
    while (room.envelope().pendingAward() != null && !handled.test(room.envelope())) {
      if (room.snapshot().nextDeadline().isAfter(clock.instant())) {
        throw awardNotSaved(null);
      }
      room = award(room);
    }
    return room;
  }

  /**
   * Adds the pending award's points and shows the room after it. From here on the transition is
   * certain, so a room that has changed meanwhile only gets this award finished, if it still needs
   * it.
   */
  private Room award(Room waiting) {
    RoomEnvelope.PendingAward award = waiting.envelope().pendingAward();
    RuntimeException failure = null;
    try {
      savePoints(afterAward(waiting, award).snapshot(), award);
    } catch (RuntimeException e) {
      logger.warn(
          "Couldn't save award {} of room {}; trying again in {}",
          award.id(),
          waiting.snapshot().roomId(),
          AWARD_RETRY_DELAY,
          e);
      failure = e;
    }
    while (true) {
      Room next = failure == null ? afterAward(waiting, award) : retryLater(waiting);
      if (stateStore.save(next.snapshot())) {
        if (failure != null) {
          throw awardNotSaved(failure);
        }
        publishUpdate(next.snapshot());
        return next;
      }
      waiting = requireRoom(waiting.snapshot().roomId(), waiting.snapshot().tenantId());
      RoomEnvelope.PendingAward pending = waiting.envelope().pendingAward();
      if (pending == null || !pending.id().equals(award.id())) {
        return waiting;
      }
    }
  }

  private Room afterAward(Room waiting, RoomEnvelope.PendingAward award) {
    return next(waiting, award.next(), award.nextDeadline(), award.awardedAt());
  }

  private Room retryLater(Room waiting) {
    return next(waiting, waiting.envelope(), nextAwardAttempt(), waiting.snapshot().updatedAt());
  }

  private void savePoints(RoomSnapshot awarded, RoomEnvelope.PendingAward award) {
    try {
      transactions.executeWithoutResult(_ -> addPoints(awarded, award));
    } catch (DuplicateKeyException e) {
      // Another instance was adding the same award's points, and has now finished.
      transactions.executeWithoutResult(_ -> addPoints(awarded, award));
    }
  }

  private void addPoints(RoomSnapshot awarded, RoomEnvelope.PendingAward award) {
    if (leaderboard.awardOnce(
        award.id(), awarded.sessionId(), awarded.tenantId(), award.points())) {
      events.publishEvent(
          new RoomRoundRevealed(
              awarded.roomId(),
              awarded.sessionId(),
              awarded.tenantId(),
              awarded.kind(),
              awarded.version(),
              award.points(),
              awarded.updatedAt()));
    }
  }

  private Instant nextAwardAttempt() {
    return clock.instant().plus(AWARD_RETRY_DELAY);
  }

  private static RoomStateException awardNotSaved(RuntimeException cause) {
    return new RoomStateException("The round's points aren't saved yet. Try again soon.", cause);
  }

  private void save(RoomSnapshot snapshot, RoomCommand command) {
    if (isExpired(command)) {
      // Saving an earlier round's points can take longer than the caller waits.
      throw new RoomStateException("This took too long, so it wasn't done. Try again.");
    }
    if (!stateStore.save(snapshot)) {
      throw new StaleRoomException(snapshot.roomId(), snapshot.version() - 1);
    }
  }

  private Room next(Room current, RoomEnvelope envelope, Instant nextDeadline, Instant now) {
    RoomSnapshot snapshot = current.snapshot();
    return new Room(
        new RoomSnapshot(
            snapshot.roomId(),
            snapshot.sessionId(),
            snapshot.tenantId(),
            snapshot.kind(),
            snapshot.version() + 1,
            json.writeValueAsBytes(envelope),
            nextDeadline,
            now),
        envelope);
  }

  private static <S> RoomCommandTracker.Outcome outcome(
      Room room, RoomGame<S> game, Viewer viewer) {
    RoomSnapshot snapshot = room.snapshot();
    return new RoomCommandTracker.Outcome(
        snapshot.roomId(),
        snapshot.sessionId(),
        snapshot.version(),
        room.envelope().gameDeadline(snapshot),
        game.view(currentState(room, game), viewer));
  }

  private void publishUpdate(RoomSnapshot snapshot) {
    RoomUpdate update = new RoomUpdate(snapshot.roomId(), snapshot.version(), snapshot.updatedAt());
    try {
      pubSub.publish(RoomUpdate.channel(snapshot.roomId()), json.writeValueAsBytes(update));
    } catch (RuntimeException e) {
      logger.warn("Couldn't announce version {} of room {}", update.version(), update.roomId(), e);
    }
  }

  private record Room(RoomSnapshot snapshot, RoomEnvelope envelope) {}

  /** Thrown when another instance saved a newer snapshot of the room first. */
  private static final class StaleRoomException extends RoomStateException {
    /** The room's version when it was read. */
    private final long version;

    StaleRoomException(UUID roomId, long version) {
      super("Room " + roomId + " is changing on another instance. Try again.");
      this.version = version;
    }
  }
}
