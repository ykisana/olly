package io.github.ykisana.olly.voting.tally;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.voting.ingest.Vote;
import io.github.ykisana.olly.voting.ingest.VoteJson;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

class VoteStreamsTopologyTests {
  private static final String VOTES_TOPIC = "olly.votes";
  private static final JsonMapper JSON = JsonMapper.builder().build();

  @Test
  void splitsAggregationIntoTwoStagesAcrossRepartitionTopic() {
    Topology topology = VoteStreamsTopology.build(VOTES_TOPIC, JSON, (_, _) -> {}, _ -> false);
    String description = topology.describe().toString();

    assertThat(description)
        .contains("Sub-topology: 0")
        .contains("Sub-topology: 1")
        .contains(VoteStreamsTopology.PARTIALS_REPARTITION + "-repartition");
  }

  @Test
  void deduplicatesVoteRetriesAndTracksLatestChoicePerParticipant() {
    List<TallySnapshot> emitted = new ArrayList<>();
    Topology topology =
        VoteStreamsTopology.build(VOTES_TOPIC, JSON, (tally, _) -> emitted.add(tally), _ -> false);

    try (TopologyTestDriver driver = new TopologyTestDriver(topology, streamProps())) {
      TestInputTopic<String, byte[]> input =
          driver.createInputTopic(VOTES_TOPIC, new StringSerializer(), new ByteArraySerializer());

      UUID interaction = UUID.randomUUID();
      UUID alice = UUID.randomUUID();
      UUID bob = UUID.randomUUID();

      Vote aliceFirst = vote(UUID.randomUUID(), interaction, alice, "a");
      sendAndPublish(driver, input, aliceFirst);
      sendAndPublish(driver, input, vote(UUID.randomUUID(), interaction, bob, "a"));
      // Re-voting the same choice with a fresh voteId must not emit a spurious snapshot.
      sendAndPublish(driver, input, vote(UUID.randomUUID(), interaction, alice, "a"));
      // Changing choices moves one count from old to new.
      sendAndPublish(driver, input, vote(UUID.randomUUID(), interaction, alice, "b"));
      // An exact retry of the first vote must not undo the change.
      sendAndPublish(driver, input, aliceFirst);
      sendAndPublish(driver, input, vote(UUID.randomUUID(), interaction, bob, "b"));

      assertThat(emitted)
          .containsExactly(
              new TallySnapshot(interaction, 1L, Map.of("a", 1L)),
              new TallySnapshot(interaction, 2L, Map.of("a", 2L)),
              new TallySnapshot(interaction, 3L, Map.of("a", 1L, "b", 1L)),
              new TallySnapshot(interaction, 4L, Map.of("a", 0L, "b", 2L)));
    }
  }

  @Test
  void countsParticipantsWhoPickedTheSameVoteId() {
    List<TallySnapshot> emitted = new ArrayList<>();
    Topology topology =
        VoteStreamsTopology.build(VOTES_TOPIC, JSON, (tally, _) -> emitted.add(tally), _ -> false);

    try (TopologyTestDriver driver = new TopologyTestDriver(topology, streamProps())) {
      TestInputTopic<String, byte[]> input =
          driver.createInputTopic(VOTES_TOPIC, new StringSerializer(), new ByteArraySerializer());
      UUID interaction = UUID.randomUUID();
      UUID voteId = UUID.randomUUID();

      send(input, vote(voteId, interaction, UUID.randomUUID(), "a"));
      sendAndPublish(driver, input, vote(voteId, interaction, UUID.randomUUID(), "b"));

      assertThat(emitted.getLast().counts()).isEqualTo(Map.of("a", 1L, "b", 1L));
    }
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"not json", "{}", "null"})
  void keepsCountingAfterARecordThatIsNotAVote(String record) {
    List<TallySnapshot> emitted = new ArrayList<>();
    Topology topology =
        VoteStreamsTopology.build(VOTES_TOPIC, JSON, (tally, _) -> emitted.add(tally), _ -> false);

    try (TopologyTestDriver driver = new TopologyTestDriver(topology, streamProps())) {
      TestInputTopic<String, byte[]> input =
          driver.createInputTopic(VOTES_TOPIC, new StringSerializer(), new ByteArraySerializer());
      UUID interaction = UUID.randomUUID();

      input.pipeInput("key", record == null ? null : record.getBytes(StandardCharsets.UTF_8));
      sendAndPublish(driver, input, vote(UUID.randomUUID(), interaction, UUID.randomUUID(), "a"));

      assertThat(emitted).containsExactly(new TallySnapshot(interaction, 1L, Map.of("a", 1L)));
    }
  }

  @Test
  void isolatesCountsAndSequencesAcrossInteractions() {
    List<TallySnapshot> emitted = new ArrayList<>();
    Topology topology =
        VoteStreamsTopology.build(VOTES_TOPIC, JSON, (tally, _) -> emitted.add(tally), _ -> false);

    try (TopologyTestDriver driver = new TopologyTestDriver(topology, streamProps())) {
      TestInputTopic<String, byte[]> input =
          driver.createInputTopic(VOTES_TOPIC, new StringSerializer(), new ByteArraySerializer());

      UUID first = UUID.randomUUID();
      UUID second = UUID.randomUUID();
      UUID voter = UUID.randomUUID();
      UUID voteId = UUID.randomUUID();

      sendAndPublish(driver, input, vote(voteId, first, voter, "yes"));
      sendAndPublish(driver, input, vote(voteId, second, voter, "no"));
      sendAndPublish(driver, input, vote(UUID.randomUUID(), first, UUID.randomUUID(), "yes"));

      assertThat(emitted)
          .containsExactly(
              new TallySnapshot(first, 1L, Map.of("yes", 1L)),
              new TallySnapshot(second, 1L, Map.of("no", 1L)),
              new TallySnapshot(first, 2L, Map.of("yes", 2L)));
    }
  }

  @Test
  void deletesWhatItKeepsAboutFinishedInteractionsOnly() {
    List<TallySnapshot> emitted = new ArrayList<>();
    Set<UUID> finished = new HashSet<>();
    Topology topology =
        VoteStreamsTopology.build(
            VOTES_TOPIC, JSON, (tally, _) -> emitted.add(tally), finished::contains);

    try (TopologyTestDriver driver = new TopologyTestDriver(topology, streamProps())) {
      TestInputTopic<String, byte[]> input =
          driver.createInputTopic(VOTES_TOPIC, new StringSerializer(), new ByteArraySerializer());
      UUID closed = UUID.randomUUID();
      UUID open = UUID.randomUUID();
      // More than one cleanup deletes.
      for (int i = 0; i < VoteStreamsTopology.MAX_DELETES; i++) {
        send(input, vote(UUID.randomUUID(), closed, UUID.randomUUID(), "a"));
      }
      Vote kept = vote(UUID.randomUUID(), open, UUID.randomUUID(), "a");
      send(input, kept);

      finished.add(closed);
      for (int i = 0; i < 3; i++) {
        driver.advanceWallClockTime(VoteStreamsTopology.CLEANUP_INTERVAL);
      }

      // Nothing waits to be published any more.
      assertThat(driver.getKeyValueStore(VoteStreamsTopology.PENDING_TALLIES_STORE).all())
          .toIterable()
          .isEmpty();
      assertThat(driver.getAllStateStores().keySet())
          .filteredOn(store -> !store.equals(VoteStreamsTopology.PENDING_TALLIES_STORE))
          .isNotEmpty()
          .allSatisfy(store ->
              assertThat(driver.getKeyValueStore(store).all())
                  .toIterable()
                  .hasSize(1)
                  .allSatisfy(
                      entry -> assertThat(entry.key.toString()).startsWith(open.toString())));
      emitted.clear();
      send(input, kept);
      sendAndPublish(driver, input, vote(UUID.randomUUID(), open, UUID.randomUUID(), "a"));
      assertThat(emitted).containsExactly(new TallySnapshot(open, 2L, Map.of("a", 2L)));
    }
  }

  private static void send(TestInputTopic<String, byte[]> topic, Vote vote) {
    topic.pipeInput(vote.participantId().toString(), VoteJson.write(JSON, vote));
  }

  private static void sendAndPublish(
      TopologyTestDriver driver, TestInputTopic<String, byte[]> topic, Vote vote) {
    send(topic, vote);
    driver.advanceWallClockTime(VoteStreamsTopology.PUBLISH_INTERVAL);
  }

  @Test
  void publishesVotesThatComeTogetherOnceWithTheTimeOfTheOldest() {
    record Published(TallySnapshot tally, Instant since) {}
    List<Published> published = new ArrayList<>();
    Topology topology =
        VoteStreamsTopology.build(
            VOTES_TOPIC,
            JSON,
            (tally, since) -> published.add(new Published(tally, since)),
            _ -> false);

    try (TopologyTestDriver driver = new TopologyTestDriver(topology, streamProps())) {
      TestInputTopic<String, byte[]> input =
          driver.createInputTopic(VOTES_TOPIC, new StringSerializer(), new ByteArraySerializer());
      UUID interaction = UUID.randomUUID();
      Instant oldest = Instant.parse("2026-01-01T00:00:00.123456789Z");

      send(input, vote(interaction, "a", oldest.plusSeconds(1)));
      send(input, vote(interaction, "b", oldest));
      sendAndPublish(driver, input, vote(interaction, "a", oldest.plusSeconds(2)));
      driver.advanceWallClockTime(VoteStreamsTopology.PUBLISH_INTERVAL);

      assertThat(published)
          .containsExactly(
              new Published(new TallySnapshot(interaction, 3L, Map.of("a", 2L, "b", 1L)), oldest));
    }
  }

  @Test
  void goesOnAfterALateVoteForAFinishedInteraction() {
    List<TallySnapshot> emitted = new ArrayList<>();
    UUID finished = UUID.randomUUID();
    UUID open = UUID.randomUUID();
    Topology topology =
        VoteStreamsTopology.build(
            VOTES_TOPIC, JSON, (tally, _) -> emitted.add(tally), finished::equals);

    try (TopologyTestDriver driver = new TopologyTestDriver(topology, streamProps())) {
      TestInputTopic<String, byte[]> input =
          driver.createInputTopic(VOTES_TOPIC, new StringSerializer(), new ByteArraySerializer());
      // Makes the next cleanup run before the vote is published.
      driver.advanceWallClockTime(
          VoteStreamsTopology.CLEANUP_INTERVAL.minus(VoteStreamsTopology.PUBLISH_INTERVAL));
      sendAndPublish(driver, input, vote(UUID.randomUUID(), finished, UUID.randomUUID(), "a"));

      sendAndPublish(driver, input, vote(UUID.randomUUID(), open, UUID.randomUUID(), "a"));

      assertThat(emitted).containsExactly(new TallySnapshot(open, 1L, Map.of("a", 1L)));
    }
  }

  @Test
  void publishesWhatWaitedWhenItsTaskMoves() {
    List<TallySnapshot> emitted = new ArrayList<>();
    Topology topology =
        VoteStreamsTopology.build(VOTES_TOPIC, JSON, (tally, _) -> emitted.add(tally), _ -> false);
    UUID interaction = UUID.randomUUID();

    try (TopologyTestDriver before = new TopologyTestDriver(topology, streamProps());
        TopologyTestDriver after = new TopologyTestDriver(topology, streamProps())) {
      TestInputTopic<String, byte[]> input =
          before.createInputTopic(VOTES_TOPIC, new StringSerializer(), new ByteArraySerializer());
      send(input, vote(UUID.randomUUID(), interaction, UUID.randomUUID(), "a"));
      before
          .getAllStateStores()
          .keySet()
          .forEach(store ->
              before
                  .getKeyValueStore(store)
                  .all()
                  .forEachRemaining(
                      entry -> after.getKeyValueStore(store).put(entry.key, entry.value)));

      after.advanceWallClockTime(VoteStreamsTopology.PUBLISH_INTERVAL);

      assertThat(emitted).containsExactly(new TallySnapshot(interaction, 1L, Map.of("a", 1L)));
    }
  }

  private static Vote vote(UUID interactionId, String choice, Instant receivedAt) {
    return new Vote(
        UUID.randomUUID(),
        interactionId,
        InteractionKind.POLL,
        UUID.randomUUID(),
        choice,
        receivedAt);
  }

  private static Vote vote(UUID voteId, UUID interactionId, UUID participantId, String choice) {
    return new Vote(
        voteId, interactionId, InteractionKind.POLL, participantId, choice, Instant.now());
  }

  private static Properties streamProps() {
    Properties props = new Properties();
    props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-vote-streams-" + UUID.randomUUID());
    props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
    return props;
  }
}
