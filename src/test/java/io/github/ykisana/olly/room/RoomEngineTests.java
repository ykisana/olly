package io.github.ykisana.olly.room;

import static java.util.concurrent.CompletableFuture.supplyAsync;
import static org.assertj.core.api.Assertions.assertThat;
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
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.transaction.PlatformTransactionManager;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@ExtendWith(OutputCaptureExtension.class)
class RoomEngineTests {
  private static final Instant T0 = Instant.parse("2026-12-19T12:00:00Z");

  @Autowired SessionService sessions;

  @Autowired LeaderboardService leaderboard;

  @Autowired ApplicationEventPublisher events;

  @Autowired PlatformTransactionManager transactions;

  @Autowired JsonMapper json;

  private MutableClock clock;
  private RoomRouter router;
  private RoomStateStore stateStore;
  private List<RoomUpdate> published;
  private AtomicReference<UUID> activeTenant;
  private RoomGames games;
  private RoomCommandTracker tracker;
  private RoomEngine engine;
  private RoomService rooms;

  @BeforeEach
  void setUp() {
    clock = new MutableClock(T0);
    router = TestRoomRouter.local();
    stateStore = TestRoomStateStore.inMemory();
    published = new CopyOnWriteArrayList<>();
    activeTenant = new AtomicReference<>(TenantContext.DEFAULT_TENANT_ID);
    games = new RoomGames(List.of(new TestCounterRoomGame(SessionKind.PROMPT)));
    tracker = new RoomCommandTracker();
    engine = engine(router);
    engine.start();
    rooms =
        new RoomService(
            sessions,
            games,
            router,
            stateStore,
            tracker,
            activeTenant::get,
            json,
            clock,
            ObservationRegistry.NOOP);
  }

  private RoomEngine engine(RoomRouter router) {
    PubSub pubSub =
        new PubSub() {
          @Override
          public void publish(String channel, byte[] payload) {
            published.add(json.readValue(payload, RoomUpdate.class));
          }

          @Override
          public Subscription subscribe(String channel, Consumer<byte[]> listener) {
            throw new UnsupportedOperationException();
          }
        };
    return new RoomEngine(
        router,
        stateStore,
        games,
        leaderboard,
        pubSub,
        tracker,
        events,
        transactions,
        json,
        clock,
        new SimpleMeterRegistry());
  }

  @AfterEach
  void tearDown() {
    engine.stop();
  }

  @Test
  void isolatesPerViewerViewsHashesTokensAndResumesSeats() {
    Session session = sessions.create(SessionKind.PROMPT);
    OpenedRoom opened = rooms.openForSession(session.getId());

    JoinedRoom alice = rooms.joinByCode(session.getJoinCode(), "Alice");
    JoinedRoom bob = rooms.joinByCode(session.getJoinCode(), "Bob");

    assertThat(alice.view().get("yourSecret").stringValue()).isEqualTo("secret-Alice");
    assertThat(bob.view().get("yourSecret").stringValue()).isEqualTo("secret-Bob");
    assertThat(opened.view().has("yourSecret")).isFalse();

    // Snapshot bytes never store plaintext host or resume tokens.
    RoomSnapshot snapshot = stateStore.find(opened.roomId()).orElseThrow();
    String serialized = new String(snapshot.state(), StandardCharsets.UTF_8);
    assertThat(serialized)
        .doesNotContain(opened.hostToken())
        .doesNotContain(alice.resumeToken())
        .doesNotContain(bob.resumeToken());

    // Resuming returns the existing participant without adding a new seat.
    ResumedRoom resumed = rooms.resume(opened.roomId(), alice.resumeToken());
    assertThat(resumed.participantId()).isEqualTo(alice.participantId());
    assertThat(resumed.displayName()).isEqualTo("Alice");
    assertThat(resumed.view().get("yourSecret").stringValue()).isEqualTo("secret-Alice");
    assertThat(rooms.find(opened.roomId()).orElseThrow().participantCount()).isEqualTo(2);

    assertThatThrownBy(() -> rooms.resume(opened.roomId(), "wrong-token"))
        .isInstanceOf(InvalidRoomTokenException.class);
  }

  @Test
  void repeatedRequestsGetTheSameRoomAndSeat() {
    Session session = sessions.create(SessionKind.PROMPT);
    String hostToken = RoomTokens.generate();
    String aliceToken = RoomTokens.generate();

    OpenedRoom opened = rooms.openForSession(session.getId(), hostToken);
    OpenedRoom openedAgain = rooms.openForSession(session.getId(), hostToken);
    List<JoinedRoom> seats =
        IntStream.range(0, 8)
            .mapToObj(i ->
                supplyAsync(
                    () -> rooms.joinByCode(session.getJoinCode(), "Alice " + i, aliceToken)))
            .toList()
            .stream()
            .map(CompletableFuture::join)
            .toList();
    JoinedRoom alice = seats.getFirst();
    JoinedRoom renamed = rooms.joinByCode(session.getJoinCode(), "Alicia", aliceToken);
    JoinedRoom bob = rooms.joinByCode(session.getJoinCode(), "Bob", RoomTokens.generate());

    assertThat(openedAgain.roomId()).isEqualTo(opened.roomId());
    assertThat(openedAgain.hostToken()).isEqualTo(hostToken);
    assertThatThrownBy(() -> rooms.openForSession(session.getId(), RoomTokens.generate()))
        .isInstanceOf(RoomStateException.class);
    assertThatThrownBy(() -> rooms.joinByCode(session.getJoinCode(), "Hanna", hostToken))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(seats).extracting(JoinedRoom::participantId).containsOnly(alice.participantId());
    assertThat(seats).extracting(JoinedRoom::displayName).containsOnly(alice.displayName());
    assertThat(renamed.displayName()).isEqualTo(alice.displayName());
    assertThat(renamed.view().get("yourSecret").stringValue())
        .isEqualTo("secret-" + alice.displayName());
    assertThat(bob.participantId()).isNotEqualTo(alice.participantId());
    assertThat(rooms.resume(opened.roomId(), aliceToken).participantId())
        .isEqualTo(alice.participantId());
    assertThat(rooms.find(opened.roomId()).orElseThrow().participantCount()).isEqualTo(2);
  }

  @Test
  void handsOutTokensEvenIfTheAnswersGetLost() {
    PubSub losesAnswers =
        new PubSub() {
          @Override
          public void publish(String channel, byte[] payload) {
            // Nobody waits any longer than this.
            clock.advanceSeconds(60);
          }

          @Override
          public Subscription subscribe(String channel, Consumer<byte[]> listener) {
            return () -> {};
          }
        };
    RoomGames games = new RoomGames(List.of(new TestCounterRoomGame(SessionKind.PROMPT)));
    RoomRouter remoteRouter = TestRoomRouter.local();
    RoomEngine core =
        new RoomEngine(
            remoteRouter,
            stateStore,
            games,
            leaderboard,
            losesAnswers,
            new RoomCommandTracker("core", losesAnswers, json),
            events,
            transactions,
            json,
            clock,
            new SimpleMeterRegistry());
    core.start();
    RoomService api =
        new RoomService(
            sessions,
            games,
            remoteRouter,
            stateStore,
            new RoomCommandTracker("api", losesAnswers, json),
            activeTenant::get,
            json,
            clock,
            ObservationRegistry.NOOP);
    try {
      Session session = sessions.create(SessionKind.PROMPT);
      OpenedRoom opened = api.openForSession(session.getId());
      JoinedRoom alice = api.joinByCode(session.getJoinCode(), "Alice");

      assertThat(rooms.resume(opened.roomId(), opened.hostToken()).viewer())
          .isEqualTo(Viewer.host());
      assertThat(rooms.resume(opened.roomId(), alice.resumeToken()).participantId())
          .isEqualTo(alice.participantId());
      assertThat(alice.view().get("yourSecret").stringValue()).isEqualTo("secret-Alice");
    } finally {
      core.stop();
    }
  }

  @Test
  void deduplicatesInputsAndAwardsPointsOnce() {
    Session session = sessions.create(SessionKind.PROMPT);
    OpenedRoom opened = rooms.openForSession(session.getId());
    JoinedRoom alice = rooms.joinByCode(session.getJoinCode(), "Alice");
    UUID inputId = UUID.randomUUID();

    RoomViewSnapshot first =
        rooms.submitInput(
            opened.roomId(),
            alice.resumeToken(),
            inputId,
            "score",
            json.readTree("{\"points\": 250}"));
    RoomViewSnapshot retry =
        rooms.submitInput(
            opened.roomId(),
            alice.resumeToken(),
            inputId,
            "score",
            json.readTree("{\"points\": 250}"));

    assertThat(retry.version()).isEqualTo(first.version());
    assertThat(leaderboard.top(session.getId()))
        .containsExactly(new LeaderboardEntry(alice.participantId(), 250L, 1));
  }

  @Test
  void logsOnlyFailuresThatTheCallerIsNotToldAbout(CapturedOutput output) {
    Session session = sessions.create(SessionKind.PROMPT);
    OpenedRoom opened = rooms.openForSession(session.getId());

    assertThatThrownBy(() -> hostInput(opened, "conflict")).isInstanceOf(RoomStateException.class);
    assertThatThrownBy(() -> hostInput(opened, "crash"))
        .isInstanceOf(UnsupportedOperationException.class);

    assertThat(output)
        .contains("failed for room " + opened.roomId(), "The game crashed.")
        .doesNotContain("Try again.");
  }

  private void hostInput(OpenedRoom opened, String kind) {
    rooms.submitInput(
        opened.roomId(), opened.hostToken(), UUID.randomUUID(), kind, json.createObjectNode());
  }

  @Test
  void resumesAbsoluteDeadlineTimersAfterFailoverToANewEngine() {
    Session session = sessions.create(SessionKind.PROMPT);
    OpenedRoom opened = rooms.openForSession(session.getId());

    RoomViewSnapshot timed =
        rooms.submitInput(
            opened.roomId(),
            opened.hostToken(),
            UUID.randomUUID(),
            "start_timer",
            json.readTree("{\"durationMillis\": 10000}"));
    assertThat(timed.nextDeadline()).isEqualTo(T0.plusSeconds(10));

    // Advance 5 seconds: deadline not yet due.
    clock.advanceSeconds(5);
    engine.tickDueRooms();
    assertThat(rooms.view(opened.roomId(), opened.hostToken()).view().get("phase").stringValue())
        .isEqualTo("TIMED");

    // Simulate failover: stop the old engine and boot a fresh engine sharing only RoomStateStore.
    engine.stop();
    RoomRouter freshRouter = TestRoomRouter.local();
    RoomEngine replacement = engine(freshRouter);
    replacement.start();
    try {
      clock.advanceSeconds(5);
      replacement.tickDueRooms();
      await().until(() -> "EXPIRED".equals(phase(opened)));

      RoomViewSnapshot afterTick = rooms.view(opened.roomId(), opened.hostToken());
      assertThat(afterTick.view().get("ticks").asInt()).isEqualTo(1);
      assertThat(afterTick.nextDeadline()).isNull();
      await()
          .untilAsserted(
              () -> assertThat(published.getLast().version()).isEqualTo(afterTick.version()));
    } finally {
      replacement.stop();
    }
  }

  @Test
  void countsATimerFromWhenItsCommandIsHandled() {
    Session session = sessions.create(SessionKind.PROMPT);
    OpenedRoom opened = rooms.openForSession(session.getId());
    RoomCommand startTimer =
        RoomCommand.input(
            UUID.randomUUID(),
            TenantContext.DEFAULT_TENANT_ID,
            UUID.randomUUID(),
            RoomTokens.hash(opened.hostToken()),
            "start_timer",
            json.readTree("{\"durationMillis\": 10000}"),
            T0);

    clock.advanceSeconds(60);
    router.route(opened.roomId(), json.writeValueAsBytes(startTimer));

    assertThat(rooms.view(opened.roomId(), opened.hostToken()).nextDeadline())
        .isEqualTo(T0.plusSeconds(70));
  }

  @Test
  void aRoomThatCannotBeReachedDoesNotHoldUpOtherTimers() {
    OpenedRoom unreachable = openWithTimer();
    OpenedRoom other = openWithTimer();
    CountDownLatch tried = new CountDownLatch(1);
    CountDownLatch gaveUp = new CountDownLatch(1);
    AtomicInteger attempts = new AtomicInteger();
    RoomRouter flakyRouter =
        new RoomRouter() {
          @Override
          public void route(UUID roomId, byte[] command) {
            if (roomId.equals(unreachable.roomId())) {
              attempts.incrementAndGet();
              tried.countDown();
              waitFor(gaveUp);
              throw new DependencyUnavailableException("partition down", null);
            }
            router.route(roomId, command);
          }

          @Override
          public Subscription subscribe(BiConsumer<UUID, byte[]> handler) {
            return router.subscribe(handler);
          }
        };
    engine.stop();
    engine = engine(flakyRouter);
    engine.start();
    clock.advanceSeconds(10);

    try {
      engine.tickDueRooms();
      waitFor(tried);
      await().until(() -> "EXPIRED".equals(phase(other)));
      engine.tickDueRooms();

      assertThat(phase(unreachable)).isEqualTo("TIMED");
      assertThat(attempts).hasValue(1);
    } finally {
      gaveUp.countDown();
    }
  }

  private OpenedRoom openWithTimer() {
    OpenedRoom opened = rooms.openForSession(sessions.create(SessionKind.PROMPT).getId());
    rooms.submitInput(
        opened.roomId(),
        opened.hostToken(),
        UUID.randomUUID(),
        "start_timer",
        json.readTree("{\"durationMillis\": 10000}"));
    return opened;
  }

  private String phase(OpenedRoom room) {
    return rooms.view(room.roomId(), room.hostToken()).view().get("phase").stringValue();
  }

  private static void waitFor(CountDownLatch latch) {
    try {
      latch.await(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Test
  void isolatesRoomsByTenant() {
    Session session = sessions.create(SessionKind.PROMPT);
    OpenedRoom opened = rooms.openForSession(session.getId());

    activeTenant.set(UUID.randomUUID());

    assertThat(rooms.find(opened.roomId())).isEmpty();
    assertThat(rooms.findBySessionId(session.getId())).isEmpty();
    assertThatThrownBy(() -> rooms.resume(opened.roomId(), opened.hostToken()))
        .isInstanceOf(RoomNotFoundException.class);
    assertThatThrownBy(() ->
            rooms.submitInput(
                opened.roomId(), opened.hostToken(), UUID.randomUUID(), "start_timer", null))
        .isInstanceOf(RoomNotFoundException.class);
  }

  private static final class MutableClock extends Clock {
    private Instant current;

    MutableClock(Instant initial) {
      this.current = initial;
    }

    void advanceSeconds(long seconds) {
      current = current.plusSeconds(seconds);
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return current;
    }
  }
}
