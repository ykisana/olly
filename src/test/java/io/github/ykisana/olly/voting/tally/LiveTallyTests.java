package io.github.ykisana.olly.voting.tally;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.voting.ingest.InMemoryVoteLog;
import io.github.ykisana.olly.voting.ingest.Vote;
import io.github.ykisana.olly.voting.ingest.VoteWindows;
import io.github.ykisana.olly.voting.stage.TestRecipes;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import tools.jackson.databind.json.JsonMapper;

class LiveTallyTests {
  private static final UUID INTERACTION = UUID.randomUUID();
  private static final Set<String> CHOICES = Set.of("1", "2", "3");
  private static final Instant NOW = Instant.parse("2026-12-31T12:00:00Z");

  private final InMemoryVoteLog log = new InMemoryVoteLog();
  private final TallyView view = new InMemoryTallyView();
  private final List<byte[]> published = new CopyOnWriteArrayList<>();
  private final JsonMapper json = JsonMapper.builder().build();
  private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
  private final VoteWindows windows = mock(VoteWindows.class);
  private LiveTally tally;

  @BeforeEach
  void setUp() {
    PubSub pubSub = new RecordingPubSub(TallySnapshot.channel(INTERACTION), published);
    tally =
        new LiveTally(
            log,
            TestRecipes.builtIn(),
            new TallyPublisher(
                windows, view, pubSub, json, Clock.fixed(NOW, ZoneOffset.UTC), meters));
    when(windows.choices(INTERACTION)).thenReturn(CHOICES);
    log.open(INTERACTION);
    tally.start();
  }

  @AfterEach
  void tearDown() {
    tally.stop();
  }

  @Test
  void countsEachParticipantsLatestChoiceOnce() {
    UUID alice = UUID.randomUUID();
    UUID bob = UUID.randomUUID();

    log.append(vote(alice, "1"));
    log.append(vote(bob, "1"));
    log.append(vote(alice, "2"));
    log.append(vote(alice, "2"));
    tally.publishChanges();

    assertThat(latest().counts()).isEqualTo(counts(1, 1, 0));
  }

  @Test
  void aRetriedVoteDoesNotUndoALaterChange() {
    Vote first = vote(UUID.randomUUID(), "1");

    log.append(first);
    log.append(vote(first.participantId(), "2"));
    log.append(first);
    tally.publishChanges();

    assertThat(latest().counts()).isEqualTo(counts(0, 1, 0));
  }

  @Test
  void countsParticipantsWhoPickedTheSameVoteId() {
    UUID voteId = UUID.randomUUID();
    for (String choice : List.of("1", "2")) {
      log.append(
          new Vote(
              voteId, INTERACTION, InteractionKind.POLL, UUID.randomUUID(), choice, Instant.now()));
    }
    tally.publishChanges();

    assertThat(latest().counts()).isEqualTo(counts(1, 1, 0));
  }

  @Test
  void publishesNoLiveCountsAfterTheFinalOnes() {
    TallySnapshot last = new TallySnapshot(INTERACTION, TallySnapshot.FINAL_SEQ, counts(2, 0, 0));
    view.put(last);

    log.append(vote(UUID.randomUUID(), "1"));
    tally.publishChanges();

    assertThat(published).isEmpty();
    assertThat(latest()).isEqualTo(last);
    assertThat(meters.get("olly.tally.delay").timer().count()).isZero();
  }

  @Test
  void publishesOnlyWhenCountsChange() {
    UUID alice = UUID.randomUUID();
    tally.publishChanges();
    log.append(vote(alice, "3"));
    tally.publishChanges();
    log.append(vote(alice, "3"));
    tally.publishChanges();

    assertThat(published).hasSize(1);
    assertThat(meters.get("olly.tally.snapshots").counter().count()).isEqualTo(1);
    assertThat(latest()).isEqualTo(new TallySnapshot(INTERACTION, 2, counts(0, 0, 1)));
  }

  @Test
  void publishesTheCountsLaterWhenPublishingFails() {
    when(windows.choices(INTERACTION))
        .thenThrow(new DataAccessResourceFailureException("database down"))
        .thenReturn(CHOICES);
    log.append(vote(UUID.randomUUID(), "1"));

    tally.publishChanges();
    tally.publishChanges();

    assertThat(latest().counts()).isEqualTo(counts(1, 0, 0));
  }

  @Test
  void measuresTheDelayFromTheOldestVoteNotShownYet() {
    when(windows.choices(INTERACTION))
        .thenThrow(new DataAccessResourceFailureException("database down"))
        .thenReturn(CHOICES);

    log.append(vote(UUID.randomUUID(), "1", NOW.minusSeconds(2)));
    log.append(vote(UUID.randomUUID(), "1", NOW.minusSeconds(3)));
    tally.publishChanges();
    log.append(vote(UUID.randomUUID(), "2", NOW.minusSeconds(1)));
    tally.publishChanges();

    Timer delay = meters.get("olly.tally.delay").timer();
    assertThat(delay.count()).isEqualTo(1);
    assertThat(delay.totalTime(TimeUnit.SECONDS)).isEqualTo(3);
  }

  @Test
  void publishesTheSnapshotAsJsonOnTheInteractionsChannel() {
    log.append(vote(UUID.randomUUID(), "2"));
    tally.publishChanges();

    assertThat(json.readValue(published.getLast(), TallySnapshot.class)).isEqualTo(latest());
  }

  @Test
  void stopsCountingOnceStopped() {
    tally.stop();
    log.append(vote(UUID.randomUUID(), "1"));
    tally.publishChanges();

    assertThat(published).isEmpty();
  }

  @RepeatedTest(5)
  void matchesARecountUnderConcurrentVoting() throws Exception {
    List<UUID> participants = IntStream.range(0, 200).mapToObj(_ -> UUID.randomUUID()).toList();
    Map<UUID, String> lastChoice = new ConcurrentHashMap<>();
    try (ExecutorService voters = Executors.newFixedThreadPool(8)) {
      for (UUID participant : participants) {
        voters.submit(() -> {
          for (int i = 0; i < 20; i++) {
            String choice = String.valueOf(ThreadLocalRandom.current().nextInt(1, 4));
            log.append(vote(participant, choice));
            lastChoice.put(participant, choice);
            if (i % 5 == 0) {
              tally.publishChanges();
            }
          }
        });
      }
    }
    tally.publishChanges();

    Map<String, Long> recount = new HashMap<>(counts(0, 0, 0));
    lastChoice.values().forEach(choice -> recount.merge(choice, 1L, Long::sum));
    assertThat(latest().counts()).isEqualTo(recount);
  }

  private TallySnapshot latest() {
    return view.latest(INTERACTION).orElseThrow();
  }

  private static Vote vote(UUID participant, String choice) {
    return vote(participant, choice, Instant.now());
  }

  private static Vote vote(UUID participant, String choice, Instant receivedAt) {
    return new Vote(
        UUID.randomUUID(), INTERACTION, InteractionKind.POLL, participant, choice, receivedAt);
  }

  private static Map<String, Long> counts(long one, long two, long three) {
    return Map.of("1", one, "2", two, "3", three);
  }

  private record RecordingPubSub(String channel, List<byte[]> published) implements PubSub {
    @Override
    public void publish(String channel, byte[] payload) {
      assertThat(channel).isEqualTo(this.channel);
      published.add(payload);
    }

    @Override
    public Subscription subscribe(String channel, Consumer<byte[]> listener) {
      throw new UnsupportedOperationException();
    }
  }
}
