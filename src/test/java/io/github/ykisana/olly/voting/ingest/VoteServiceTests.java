package io.github.ykisana.olly.voting.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.ParticipantPrincipal;
import io.github.ykisana.olly.identity.CurrentPrincipal;
import io.github.ykisana.olly.identity.TenantContext;
import io.github.ykisana.olly.session.InteractionClosed;
import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.voting.stage.Recipes;
import io.github.ykisana.olly.voting.stage.TestRecipes;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.dao.DataAccessResourceFailureException;

class VoteServiceTests {
  private static final Instant NOW = Instant.parse("2026-12-09T12:00:00Z");
  private static final UUID INTERACTION = UUID.randomUUID();
  private static final Recipes RECIPES = TestRecipes.builtIn();

  private final List<Vote> appended = new CopyOnWriteArrayList<>();
  private final UUID participant = UUID.randomUUID();
  private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
  private final AtomicReference<Instant> now = new AtomicReference<>(NOW);
  private final VoteWindows windows = mock(VoteWindows.class);
  private VoteService votes;

  @BeforeEach
  void setUp() {
    votes = service(new RecordingVoteLog(appended::add));
    open(INTERACTION, TenantContext.DEFAULT_TENANT_ID);
  }

  @Test
  void appendsAVoteWithTheTimeItWasReceived() {
    UUID voteId = UUID.randomUUID();

    votes.cast(INTERACTION, voteId, participant, "2");

    assertThat(appended)
        .containsExactly(
            new Vote(voteId, INTERACTION, InteractionKind.POLL, participant, "2", NOW));
  }

  @Test
  void appendsEachNewVoteFromTheSameParticipant() {
    votes.cast(INTERACTION, UUID.randomUUID(), participant, "1");
    votes.cast(INTERACTION, UUID.randomUUID(), participant, "2");

    assertThat(appended).extracting(Vote::choice).containsExactly("1", "2");
  }

  @Test
  void rejectsChoicesTheInteractionDoesNotOffer() {
    assertThatThrownBy(() -> votes.cast(INTERACTION, UUID.randomUUID(), participant, "3"))
        .isInstanceOf(InvalidVoteException.class)
        .hasMessageContaining("Choice '3'");
    assertThat(appended).isEmpty();
  }

  @Test
  void rejectsVotesForInteractionsThatAreNotOpen() {
    UUID unknown = UUID.randomUUID();
    votes.cast(INTERACTION, UUID.randomUUID(), participant, "1");
    appended.clear();
    when(windows.findOpen(TenantContext.DEFAULT_TENANT_ID, INTERACTION))
        .thenReturn(Optional.empty());
    votes.on(new InteractionClosed(INTERACTION, TenantContext.DEFAULT_TENANT_ID, NOW));

    assertThatThrownBy(() -> votes.cast(INTERACTION, UUID.randomUUID(), participant, "1"))
        .isInstanceOf(InteractionNotOpenException.class);
    assertThatThrownBy(() -> votes.cast(unknown, UUID.randomUUID(), participant, "1"))
        .isInstanceOf(InteractionNotOpenException.class);
    assertThat(appended).isEmpty();
  }

  @Test
  void rejectsVotesForAnotherTenantsInteraction() {
    UUID other = UUID.randomUUID();
    open(other, UUID.randomUUID());

    assertThatThrownBy(() -> votes.cast(other, UUID.randomUUID(), participant, "1"))
        .isInstanceOf(InteractionNotOpenException.class);
  }

  @Test
  void rejectsQuizVotesOnceAnotherInstanceHasClosedTheQuiz() {
    UUID quiz = UUID.randomUUID();
    open(quiz, TenantContext.DEFAULT_TENANT_ID, InteractionKind.QUIZ, "2");
    votes.cast(quiz, UUID.randomUUID(), participant, "1");
    when(windows.findOpen(TenantContext.DEFAULT_TENANT_ID, quiz)).thenReturn(Optional.empty());

    assertThatThrownBy(() -> votes.cast(quiz, UUID.randomUUID(), participant, "2"))
        .isInstanceOf(InteractionNotOpenException.class);
  }

  @Test
  void rejectsPollVotesSoonAfterAnotherInstanceHasClosedThePoll() {
    votes.cast(INTERACTION, UUID.randomUUID(), participant, "1");
    when(windows.findOpen(TenantContext.DEFAULT_TENANT_ID, INTERACTION))
        .thenReturn(Optional.empty());

    await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(() ->
            assertThatThrownBy(() -> votes.cast(INTERACTION, UUID.randomUUID(), participant, "2"))
                .isInstanceOf(InteractionNotOpenException.class));
  }

  @Test
  void doesNotConfirmAVoteWhenTheClockPassedTheCloseWhileItWasStored() {
    VoteService slow =
        service(
            new RecordingVoteLog(_ -> {
              now.set(NOW.plusSeconds(3));
              when(windows.findOpen(TenantContext.DEFAULT_TENANT_ID, INTERACTION))
                  .thenReturn(Optional.empty());
            }));

    assertThatThrownBy(() -> slow.cast(INTERACTION, UUID.randomUUID(), participant, "1"))
        .isInstanceOf(VoteNotConfirmedException.class);
  }

  @Test
  void acknowledgesARetryOnlyIfItsOwnAppendSucceeds() throws Exception {
    CountDownLatch appending = new CountDownLatch(1);
    CountDownLatch finishAppend = new CountDownLatch(1);
    AtomicInteger appends = new AtomicInteger();
    VoteService slow =
        service(
            new RecordingVoteLog(_ -> {
              if (appends.incrementAndGet() > 1) {
                throw new IllegalStateException("log unavailable");
              }
              appending.countDown();
              awaitUninterruptibly(finishAppend);
            }));
    UUID voteId = UUID.randomUUID();
    try (ExecutorService clients = Executors.newVirtualThreadPerTaskExecutor()) {
      Future<?> original = clients.submit(() -> slow.cast(INTERACTION, voteId, participant, "1"));
      try {
        assertThat(appending.await(10, TimeUnit.SECONDS)).isTrue();

        assertThatThrownBy(() -> slow.cast(INTERACTION, voteId, participant, "1"))
            .isInstanceOf(IllegalStateException.class);
      } finally {
        finishAppend.countDown();
      }
      assertThat(original).succeedsWithin(Duration.ofSeconds(10));
    }
  }

  private void open(UUID interactionId, UUID tenantId) {
    open(interactionId, tenantId, InteractionKind.POLL, null);
  }

  private void open(UUID interactionId, UUID tenantId, InteractionKind kind, String correctChoice) {
    VoteWindow window =
        new VoteWindow(
            interactionId,
            tenantId,
            UUID.randomUUID(),
            kind,
            "[\"1\",\"2\"]",
            correctChoice,
            "",
            VoteWindow.State.OPEN,
            NOW,
            null,
            null,
            0);
    when(windows.findOpen(tenantId, interactionId)).thenReturn(Optional.of(window));
    when(windows.choices(window)).thenReturn(Set.of("1", "2"));
  }

  private VoteService service(VoteLog log) {
    return service(log, Optional::empty);
  }

  private VoteService service(VoteLog log, CurrentPrincipal principals) {
    return new VoteService(
        log,
        RECIPES,
        windows,
        () -> TenantContext.DEFAULT_TENANT_ID,
        principals,
        ((InstantSource) now::get).withZone(ZoneOffset.UTC),
        new Binder(List.of()).bindOrCreate("olly", OllyProperties.class),
        meters);
  }

  @Test
  void countsAcceptedAndRejectedVotes() {
    votes.cast(INTERACTION, UUID.randomUUID(), participant, "1");
    votes.cast(INTERACTION, UUID.randomUUID(), participant, "2");
    assertThatThrownBy(() -> votes.cast(INTERACTION, UUID.randomUUID(), participant, "9"))
        .isInstanceOf(InvalidVoteException.class);
    assertThatThrownBy(() -> votes.cast(UUID.randomUUID(), UUID.randomUUID(), participant, "1"))
        .isInstanceOf(InteractionNotOpenException.class);

    assertThat(meters.get("olly.votes.accepted").counter().count()).isEqualTo(2);
    assertThat(meters.get("olly.votes.accept.duration").timer().count()).isEqualTo(2);
    assertThat(meters.get("olly.votes.rejected").tag("reason", "invalid").counter().count())
        .isEqualTo(1);
    assertThat(meters.get("olly.votes.rejected").tag("reason", "not_open").counter().count())
        .isEqualTo(1);
  }

  static Stream<Arguments> appendFailures() {
    return Stream.of(
        arguments(new DependencyUnavailableException("Kafka down", null), "unavailable"),
        arguments(new IllegalStateException("Topic missing"), "failed"));
  }

  @ParameterizedTest
  @MethodSource("appendFailures")
  void countsVotesThatCantBeStored(RuntimeException failure, String reason) {
    VoteLog down = mock(VoteLog.class);
    doThrow(failure).when(down).append(any());

    assertThatThrownBy(
            () -> service(down).cast(INTERACTION, UUID.randomUUID(), UUID.randomUUID(), "1"))
        .isSameAs(failure);

    assertThat(meters.get("olly.votes.rejected").tag("reason", reason).counter().count())
        .isEqualTo(1);
    assertThat(meters.get("olly.votes.accept.duration").timer().count()).isZero();
  }

  @Test
  void countsVotesThatCantBeCheckedWithoutTheDatabase() {
    when(windows.findOpen(TenantContext.DEFAULT_TENANT_ID, INTERACTION))
        .thenThrow(new DataAccessResourceFailureException("PostgreSQL down"));

    assertThatThrownBy(() -> votes.cast(INTERACTION, UUID.randomUUID(), participant, "1"))
        .isInstanceOf(DataAccessResourceFailureException.class);

    assertThat(meters.get("olly.votes.rejected").tag("reason", "unavailable").counter().count())
        .isEqualTo(1);
  }

  @Test
  void rejectsVoteWhenParticipantPrincipalMismatchesRequestedParticipant() {
    UUID authenticatedId = UUID.randomUUID();
    UUID otherId = UUID.randomUUID();
    List<Vote> recorded = new CopyOnWriteArrayList<>();
    VoteService bound =
        service(
            new RecordingVoteLog(recorded::add),
            () ->
                Optional.of(
                    new ParticipantPrincipal(TenantContext.DEFAULT_TENANT_ID, authenticatedId)));

    assertThatThrownBy(() -> bound.cast(INTERACTION, UUID.randomUUID(), otherId, "1"))
        .isInstanceOf(ParticipantMismatchException.class);
    assertThat(recorded).isEmpty();
    assertThat(meters.get("olly.votes.rejected").tag("reason", "invalid").counter().count())
        .isEqualTo(1);

    bound.cast(INTERACTION, UUID.randomUUID(), authenticatedId, "1");
    assertThat(recorded).hasSize(1);
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private record RecordingVoteLog(Consumer<Vote> onAppend) implements VoteLog {
    @Override
    public String open(UUID interactionId) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void append(Vote vote) {
      onAppend.accept(vote);
    }

    @Override
    public void replay(UUID interactionId, String start, Consumer<Vote> votes) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void release(UUID interactionId) {
      throw new UnsupportedOperationException();
    }
  }
}
