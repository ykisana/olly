package io.github.ykisana.olly.room;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.identity.TenantContext;
import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.github.ykisana.olly.room.routing.RoomRouter;
import io.github.ykisana.olly.room.routing.TestRoomRouter;
import io.github.ykisana.olly.room.state.RoomSnapshot;
import io.github.ykisana.olly.room.state.RoomStateStore;
import io.github.ykisana.olly.room.state.TestRoomStateStore;
import io.github.ykisana.olly.session.Session;
import io.github.ykisana.olly.session.SessionKind;
import io.github.ykisana.olly.session.SessionService;
import io.github.ykisana.olly.voting.leaderboard.LeaderboardEntry;
import io.github.ykisana.olly.voting.leaderboard.LeaderboardService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@RecordApplicationEvents
class RoomAwardRecoveryTests {
  @Autowired SessionService sessions;
  @Autowired RoomGames games;
  @Autowired LeaderboardService leaderboard;
  @Autowired ApplicationEventPublisher events;
  @Autowired PlatformTransactionManager database;
  @Autowired JsonMapper json;
  @Autowired ApplicationEvents published;

  private final HookedStore store = new HookedStore(TestRoomStateStore.inMemory());
  private final RecordingRouter router = new RecordingRouter(TestRoomRouter.local());
  private final RecordingRouter otherRouter = new RecordingRouter(TestRoomRouter.local());
  private final RoomCommandTracker tracker = new RoomCommandTracker();
  private Instant now = Instant.parse("2026-12-30T12:00:00Z");
  private final Clock clock = ((InstantSource) () -> now).withZone(ZoneOffset.UTC);
  private boolean databaseDown;
  private Runnable whileSavingPoints;
  private RoomEngine engine;
  private RoomEngine otherEngine;
  private RoomService rooms;
  private Session session;
  private OpenedRoom room;
  private JoinedRoom alice;
  private JoinedRoom bob;

  @BeforeEach
  void setUp() {
    engine = engine(router, tracker);
    otherEngine = engine(otherRouter, tracker);
    engine.start();
    otherEngine.start();
    rooms = service(router);
    session = sessions.create(SessionKind.PROMPT);
    room = rooms.openForSession(session.getId());
    alice = rooms.joinByCode(session.getJoinCode(), "Alice");
    bob = rooms.joinByCode(session.getJoinCode(), "Bob");
  }

  @AfterEach
  void tearDown() {
    engine.stop();
    otherEngine.stop();
  }

  @Test
  void showsTheRoundOnlyOnceItsPointsAreSaved() {
    RoomViewSnapshot voting = playUntilTheLastVote();
    databaseDown = true;
    UUID lastVote = UUID.randomUUID();

    assertThatThrownBy(() -> vote(bob, lastVote)).isInstanceOf(RoomStateException.class);
    assertThat(phase()).isEqualTo("VOTING");
    assertThat(rooms.view(room.roomId(), room.hostToken()).nextDeadline())
        .isEqualTo(voting.nextDeadline());
    assertThat(leaderboard.top(session.getId())).isEmpty();

    databaseDown = false;
    assertThatThrownBy(() -> vote(bob, lastVote))
        .as("a retry before the next attempt is due")
        .isInstanceOf(RoomStateException.class);
    now = now.plus(Duration.ofSeconds(2));
    tick(engine);

    assertAwardedOnce();
    assertThat(vote(bob, lastVote).view().get("phase").stringValue()).isEqualTo("REVEAL");
  }

  @Test
  void awardsOnceWhenTheInstanceStopsAfterSavingThePoints() {
    playUntilTheLastVote();
    store.beforeSave(
        2,
        () -> {
          throw new DataAccessResourceFailureException("the instance stopped here");
        });

    assertThatThrownBy(() -> vote(bob, UUID.randomUUID()))
        .isInstanceOf(DataAccessResourceFailureException.class);
    engine.stop();
    now = now.plus(Duration.ofSeconds(2));
    tick(otherEngine);

    assertAwardedOnce();
  }

  @ParameterizedTest(name = "before save {0}")
  @ValueSource(ints = {1, 2})
  void awardsOnceWhenTwoInstancesHandleTheSameVote(int save) {
    playUntilTheLastVote();
    store.beforeSave(save, () -> otherRouter.route(room.roomId(), router.last));

    RoomViewSnapshot answer = vote(bob, UUID.randomUUID());

    assertThat(answer.view().get("phase").stringValue()).isEqualTo("REVEAL");
    assertAwardedOnce();
  }

  @Test
  void answersTheSameVoteWhileAnotherInstanceIsSavingItsPoints() throws Exception {
    playUntilTheLastVote();
    RoomCommandTracker thirdTracker = new RoomCommandTracker();
    RoomRouter thirdRouter = TestRoomRouter.local();
    RoomEngine third = engine(thirdRouter, thirdTracker);
    third.start();
    try (ExecutorService instance = Executors.newSingleThreadExecutor()) {
      AtomicReference<Future<RoomCommandTracker.Outcome>> answer = new AtomicReference<>();
      whileSavingPoints =
          () -> {
            answer.set(
                instance.submit(
                    () -> answerTo(thirdRouter, thirdTracker, room.roomId(), router.last)));
            assertThat(answer.get()).failsWithin(Duration.ofMillis(500));
          };

      vote(bob, UUID.randomUUID());

      assertThat(answer.get().get(10, TimeUnit.SECONDS).view().get("phase").stringValue())
          .isEqualTo("REVEAL");
      assertAwardedOnce();
    } finally {
      third.stop();
    }
  }

  @Test
  void keepsAVoteThatAnotherInstanceSavedFirst() {
    playUntilVoting();
    byte[] bobsVote = voteCommand(bob);
    store.beforeSave(1, () -> otherRouter.route(room.roomId(), bobsVote));

    vote(alice, UUID.randomUUID());

    assertAwardedOnce();
  }

  /** The input is then too old for the room to remember that it was handled. */
  @ParameterizedTest(name = "{0}")
  @EnumSource
  void doesNotCloseALaterRoundWhenAnotherInstanceHandledTheSameInputLongBefore(Pause pause) {
    playUntilVoting();
    vote(alice, UUID.randomUUID());
    RoomEngine third = engine(TestRoomRouter.local(), tracker);
    third.start();
    Runnable closeElsewhere = () -> otherRouter.route(room.roomId(), router.last);
    Runnable finishElsewhere =
        () -> {
          now = now.plus(Duration.ofSeconds(2));
          tick(third);
          playALaterRound();
        };
    switch (pause) {
      case BEFORE_THE_PENDING_AWARD ->
          store.beforeSave(
              1,
              () -> {
                closeElsewhere.run();
                playALaterRound();
              });
      case BEFORE_SHOWING_THE_ROUND -> store.beforeSave(2, finishElsewhere);
      case BEFORE_SHOWING_THE_ROUND_FOR_ANOTHER_INSTANCE ->
          store.beforeSave(
              2,
              () -> {
                store.beforeSave(1, finishElsewhere);
                closeElsewhere.run();
              });
    }

    input(rooms, room.hostToken(), "close_voting", Map.of());

    assertThat(phase()).isEqualTo("VOTING");
    assertThat(leaderboard.top(session.getId()))
        .extracting(LeaderboardEntry::score)
        .containsExactly(300L);
    assertThat(published.stream(RoomRoundRevealed.class)).hasSize(1);
  }

  private enum Pause {
    BEFORE_THE_PENDING_AWARD,
    BEFORE_SHOWING_THE_ROUND,
    BEFORE_SHOWING_THE_ROUND_FOR_ANOTHER_INSTANCE
  }

  private void playALaterRound() {
    RoomService others = service(otherRouter);
    playUntilVoting(others);
    for (int i = 0; i < RoomEnvelope.MAX_RECENT_INPUTS; i++) {
      vote(others, alice, UUID.randomUUID());
    }
  }

  @Test
  void answersWithTheRoundWhenAnotherInstanceSavedItsPointsMeanwhile() {
    playUntilTheLastVote();
    databaseDown = true;
    store.beforeSave(
        2,
        () -> {
          databaseDown = false;
          now = now.plus(Duration.ofSeconds(2));
          tick(otherEngine);
        });

    assertThat(vote(bob, UUID.randomUUID()).view().get("phase").stringValue()).isEqualTo("REVEAL");
    assertAwardedOnce();
  }

  @Test
  void answersAnInputWhoseOwnPointsAnotherInstanceSavedAfterEarlierOnes() {
    games = new RoomGames(List.of(new TestCounterRoomGame(SessionKind.PROMPT)));
    RecordingRouter scoringRouter = new RecordingRouter(TestRoomRouter.local());
    RoomRouter stoppingRouter = TestRoomRouter.local();
    engine(scoringRouter, tracker).start();
    engine(stoppingRouter, new RoomCommandTracker()).start();
    RoomService scoring = service(scoringRouter);
    Session other = sessions.create(SessionKind.PROMPT);
    UUID roomId = scoring.openForSession(other.getId()).roomId();
    String carol = scoring.joinByCode(other.getJoinCode(), "Carol").resumeToken();
    Runnable score =
        () ->
            scoring.submitInput(
                roomId, carol, UUID.randomUUID(), "score", json.valueToTree(Map.of("points", 100)));
    databaseDown = true;
    assertThatThrownBy(score::run).isInstanceOf(RoomStateException.class);
    databaseDown = false;
    now = now.plus(Duration.ofSeconds(2));
    store.beforeSave(
        1,
        () -> {
          store.beforeSave(
              3,
              () -> {
                throw new DataAccessResourceFailureException("the instance stopped here");
              });
          stoppingRouter.route(roomId, scoringRouter.last);
        });

    score.run();

    assertThat(leaderboard.top(other.getId()))
        .extracting(LeaderboardEntry::score)
        .containsExactly(200L);
  }

  @Test
  void answersHandledCommandsAgainWhileALaterOnesPointsAreNotSaved() {
    byte[] join = router.last;
    playUntilVoting();
    vote(alice, UUID.randomUUID());
    byte[] vote = router.last;
    databaseDown = true;
    assertThatThrownBy(() -> input(rooms, room.hostToken(), "close_voting", Map.of()))
        .isInstanceOf(RoomStateException.class);

    assertThat(answerTo(room.roomId(), join).view().get("phase").stringValue()).isEqualTo("VOTING");
    assertThat(answerTo(room.roomId(), vote).view().get("phase").stringValue()).isEqualTo("VOTING");
  }

  @Test
  void keepsThePointsWhenTheCallersTransactionRollsBack() {
    playUntilTheLastVote();

    new TransactionTemplate(database)
        .executeWithoutResult(transaction -> {
          vote(bob, UUID.randomUUID());
          transaction.setRollbackOnly();
        });

    assertAwardedOnce();
  }

  @Test
  void answersRepeatedOpensAndJoinsWithoutChangingTheRoom() {
    Session other = sessions.create(SessionKind.PROMPT);
    OpenedRoom opened = rooms.openForSession(other.getId());
    byte[] open = router.last;
    rooms.joinByCode(other.getJoinCode(), "Carol");
    byte[] join = router.last;

    assertThat(answerTo(opened.roomId(), join).version()).isEqualTo(2);
    assertThat(answerTo(opened.roomId(), open).version()).isEqualTo(2);
  }

  @Test
  void leavesACommandToBeDeliveredAgainWhileTheRoomCantBeSaved() {
    byte[] join = carolJoins("local");
    store.beforeSave(
        1,
        () -> {
          throw new DependencyUnavailableException("store down", null);
        });

    assertThatThrownBy(() -> router.route(room.roomId(), join))
        .isInstanceOf(DependencyUnavailableException.class);
    assertThat(participants()).isEqualTo(2);

    router.route(room.roomId(), join);
    assertThat(participants()).isEqualTo(3);
  }

  @Test
  void handlesACommandWhoseAnswerCantBeSent() {
    RoomRouter thirdRouter = TestRoomRouter.local();
    PubSub down = new UnavailablePubSub();
    RoomEngine third = engine(thirdRouter, new RoomCommandTracker("core", down, json), down);
    third.start();
    try {
      byte[] join = carolJoins("api");

      assertThatNoException().isThrownBy(() -> thirdRouter.route(room.roomId(), join));

      assertThat(participants()).isEqualTo(3);
    } finally {
      third.stop();
    }
  }

  @Test
  void dropsACommandWhoseCallerStoppedWaiting() {
    byte[] join = carolJoins("local");
    now = now.plusSeconds(16);

    router.route(room.roomId(), join);

    assertThat(participants()).isEqualTo(2);
  }

  @Test
  void doesNotDoWhatACommandAsksOnceItsCallerStoppedWaitingForAnEarlierAward() {
    playUntilTheLastVote();
    databaseDown = true;
    assertThatThrownBy(() -> vote(bob, UUID.randomUUID())).isInstanceOf(RoomStateException.class);
    databaseDown = false;
    now = now.plusSeconds(3);
    byte[] join = carolJoins("local");
    whileSavingPoints = () -> now = now.plusSeconds(16);

    router.route(room.roomId(), join);

    assertThat(phase()).isEqualTo("REVEAL");
    assertThat(participants()).isEqualTo(2);
  }

  /** Carol joining, sent by an instance that waits 15 seconds for the answer. */
  private byte[] carolJoins(String sender) {
    return json.writeValueAsBytes(
        RoomCommand.join(
                UUID.randomUUID(),
                TenantContext.DEFAULT_TENANT_ID,
                UUID.randomUUID(),
                "Carol",
                RoomTokens.hash(RoomTokens.generate()),
                now)
            .awaitedBy(sender, now.plusSeconds(15)));
  }

  private void tick(RoomEngine engine) {
    engine.tickDueRooms();
    await().until(() -> store.findDueRooms(now).isEmpty());
  }

  private int participants() {
    return rooms.find(room.roomId()).orElseThrow().participantCount();
  }

  private void assertAwardedOnce() {
    assertThat(phase()).isEqualTo("REVEAL");
    assertThat(leaderboard.top(session.getId()))
        .extracting(LeaderboardEntry::score)
        .containsExactly(300L, 300L);
    assertThat(published.stream(RoomRoundRevealed.class))
        .singleElement()
        .satisfies(event ->
            assertThat(event.version())
                .isEqualTo(rooms.view(room.roomId(), room.hostToken()).version()));
  }

  private RoomViewSnapshot playUntilTheLastVote() {
    playUntilVoting();
    return vote(alice, UUID.randomUUID());
  }

  private void playUntilVoting() {
    playUntilVoting(rooms);
  }

  private void playUntilVoting(RoomService rooms) {
    input(rooms, room.hostToken(), "start_round", Map.of("prompt", "Best snack?"));
    input(rooms, alice.resumeToken(), "submit", Map.of("text", "Pretzels"));
    input(rooms, bob.resumeToken(), "submit", Map.of("text", "Popcorn"));
  }

  private RoomViewSnapshot vote(JoinedRoom player, UUID inputId) {
    return vote(rooms, player, inputId);
  }

  private RoomViewSnapshot vote(RoomService rooms, JoinedRoom player, UUID inputId) {
    return rooms.submitInput(
        room.roomId(), player.resumeToken(), inputId, "vote", json.valueToTree(ballot(player)));
  }

  private byte[] voteCommand(JoinedRoom player) {
    return json.writeValueAsBytes(
        RoomCommand.input(
            UUID.randomUUID(),
            TenantContext.DEFAULT_TENANT_ID,
            UUID.randomUUID(),
            RoomTokens.hash(player.resumeToken()),
            "vote",
            json.valueToTree(ballot(player)),
            now));
  }

  /** A vote for the other player's answer, or any answer once the round is over. */
  private Map<String, Object> ballot(JoinedRoom player) {
    JsonNode submissions =
        rooms.view(room.roomId(), player.resumeToken()).view().get("submissions");
    for (JsonNode submission : submissions) {
      if (!submission.path("isOwn").asBoolean()) {
        return Map.of("submissionId", submission.get("id").stringValue());
      }
    }
    throw new AssertionError("Nothing to vote for in " + submissions);
  }

  private void input(RoomService rooms, String token, String kind, Map<String, Object> payload) {
    rooms.submitInput(room.roomId(), token, UUID.randomUUID(), kind, json.valueToTree(payload));
  }

  private String phase() {
    return rooms.view(room.roomId(), room.hostToken()).view().get("phase").stringValue();
  }

  private RoomCommandTracker.Outcome answerTo(UUID roomId, byte[] command) {
    return answerTo(router, tracker, roomId, command);
  }

  private RoomCommandTracker.Outcome answerTo(
      RoomRouter router, RoomCommandTracker tracker, UUID roomId, byte[] command) {
    UUID commandId = json.readValue(command, RoomCommand.class).commandId();
    CompletableFuture<RoomCommandTracker.Outcome> answer = tracker.register(commandId);
    router.route(roomId, command);
    return tracker.await(commandId, answer, Duration.ofSeconds(15));
  }

  private RoomService service(RoomRouter router) {
    return new RoomService(
        sessions,
        games,
        router,
        store,
        tracker,
        () -> TenantContext.DEFAULT_TENANT_ID,
        json,
        clock,
        ObservationRegistry.NOOP);
  }

  private RoomEngine engine(RoomRouter router, RoomCommandTracker tracker) {
    return engine(router, tracker, new NoPubSub());
  }

  private RoomEngine engine(RoomRouter router, RoomCommandTracker tracker, PubSub pubSub) {
    return new RoomEngine(
        router,
        store,
        games,
        leaderboard,
        pubSub,
        tracker,
        this::publish,
        new BreakableDatabase(),
        json,
        clock,
        new SimpleMeterRegistry());
  }

  private void publish(Object event) {
    events.publishEvent(event);
    if (whileSavingPoints != null) {
      Runnable hook = whileSavingPoints;
      whileSavingPoints = null;
      hook.run();
    }
  }

  private final class BreakableDatabase implements PlatformTransactionManager {
    @Override
    public TransactionStatus getTransaction(TransactionDefinition definition) {
      if (databaseDown) {
        throw new DataAccessResourceFailureException("database down");
      }
      return database.getTransaction(definition);
    }

    @Override
    public void commit(TransactionStatus status) {
      database.commit(status);
    }

    @Override
    public void rollback(TransactionStatus status) {
      database.rollback(status);
    }
  }

  private static final class RecordingRouter implements RoomRouter {
    private final RoomRouter router;
    private byte[] last;

    RecordingRouter(RoomRouter router) {
      this.router = router;
    }

    @Override
    public void route(UUID roomId, byte[] command) {
      last = command;
      router.route(roomId, command);
    }

    @Override
    public Subscription subscribe(BiConsumer<UUID, byte[]> handler) {
      return router.subscribe(handler);
    }
  }

  /** Runs a hook right before one of the next saves. */
  private static final class HookedStore implements RoomStateStore {
    private final RoomStateStore store;
    private int savesUntilHook;
    private Runnable hook;

    HookedStore(RoomStateStore store) {
      this.store = store;
    }

    void beforeSave(int nth, Runnable hook) {
      this.savesUntilHook = nth;
      this.hook = hook;
    }

    @Override
    public boolean save(RoomSnapshot snapshot) {
      if (hook != null && --savesUntilHook == 0) {
        Runnable due = hook;
        hook = null;
        due.run();
      }
      return store.save(snapshot);
    }

    @Override
    public Optional<RoomSnapshot> find(UUID roomId) {
      return store.find(roomId);
    }

    @Override
    public Optional<RoomSnapshot> findBySessionId(UUID sessionId) {
      return store.findBySessionId(sessionId);
    }

    @Override
    public List<UUID> findDueRooms(Instant now) {
      return store.findDueRooms(now);
    }

    @Override
    public void delete(UUID roomId) {
      store.delete(roomId);
    }
  }

  private static final class NoPubSub implements PubSub {
    @Override
    public void publish(String channel, byte[] payload) {}

    @Override
    public Subscription subscribe(String channel, Consumer<byte[]> listener) {
      return () -> {};
    }
  }

  private static final class UnavailablePubSub implements PubSub {
    @Override
    public void publish(String channel, byte[] payload) {
      throw new DependencyUnavailableException("pub/sub down", null);
    }

    @Override
    public Subscription subscribe(String channel, Consumer<byte[]> listener) {
      return () -> {};
    }
  }
}
