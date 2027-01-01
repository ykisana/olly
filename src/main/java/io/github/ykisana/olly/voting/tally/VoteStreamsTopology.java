package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.voting.ingest.Vote;
import io.github.ykisana.olly.voting.ingest.VoteJson;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

/**
 * Two-stage Kafka Streams topology for horizontally scaled vote counting:
 *
 * <ol>
 *   <li>Stage 1 consumes {@code <prefix>.votes} keyed by {@code participantId}, deduplicates
 *       retried {@code voteId}s, tracks each participant's latest choice per interaction, and
 *       maintains per-partition partial choice counts.
 *   <li>Stage 2 repartitions partial counts by {@code interactionId}, merges every partition's
 *       latest partial counts idempotently, assigns a monotonic state-backed sequence number, and
 *       emits {@link TallySnapshot} updates, each with every change since the one before.
 * </ol>
 *
 * <p>Both stages delete what they keep about an interaction once it's finished. Its partial counts
 * go last, so that an interrupted cleanup goes on after a restart. Counts published after that are
 * wrong, so an interaction is only finished once its final counts can't be replaced.
 */
final class VoteStreamsTopology {
  private static final Logger logger = LoggerFactory.getLogger(VoteStreamsTopology.class);

  static final String SEEN_VOTES_STORE = "seen-votes";
  static final String PARTICIPANT_VOTES_STORE = "participant-votes";
  static final String PARTITION_PARTIALS_STORE = "partition-partials";
  static final String INTERACTION_PARTIALS_STORE = "interaction-partials";
  static final String PENDING_TALLIES_STORE = "pending-tallies";
  static final String PARTIALS_REPARTITION = "vote-partials";

  /** How long votes wait for others to be published with. */
  static final Duration PUBLISH_INTERVAL = Duration.ofMillis(100);

  static final Duration CLEANUP_INTERVAL = Duration.ofSeconds(1);

  /** Keeps the cleanup of a big interaction from holding up the live counts of others. */
  static final int MAX_DELETES = 10_000;

  private VoteStreamsTopology() {}

  static Topology build(
      String votesTopic,
      JsonMapper json,
      BiConsumer<TallySnapshot, Instant> publisher,
      Predicate<UUID> finished) {
    StreamsBuilder builder = new StreamsBuilder();
    builder.addStateStore(
        Stores.keyValueStoreBuilder(
            Stores.inMemoryKeyValueStore(SEEN_VOTES_STORE), Serdes.String(), Serdes.String()));
    builder.addStateStore(
        Stores.keyValueStoreBuilder(
            Stores.inMemoryKeyValueStore(PARTICIPANT_VOTES_STORE),
            Serdes.String(),
            Serdes.String()));
    builder.addStateStore(
        Stores.keyValueStoreBuilder(
            Stores.inMemoryKeyValueStore(PARTITION_PARTIALS_STORE),
            Serdes.String(),
            Serdes.ByteArray()));
    builder.addStateStore(
        Stores.keyValueStoreBuilder(
            Stores.inMemoryKeyValueStore(INTERACTION_PARTIALS_STORE),
            Serdes.String(),
            Serdes.ByteArray()));
    builder.addStateStore(
        Stores.keyValueStoreBuilder(
            Stores.inMemoryKeyValueStore(PENDING_TALLIES_STORE), Serdes.String(), Serdes.String()));

    KStream<String, byte[]> votes =
        builder.stream(votesTopic, Consumed.with(Serdes.String(), Serdes.ByteArray()));

    KStream<String, byte[]> partials =
        votes.process(
            () -> new ParticipantVoteProcessor(json, finished),
            SEEN_VOTES_STORE,
            PARTICIPANT_VOTES_STORE,
            PARTITION_PARTIALS_STORE);

    KStream<String, byte[]> byInteraction =
        partials.repartition(
            Repartitioned.with(Serdes.String(), Serdes.ByteArray()).withName(PARTIALS_REPARTITION));

    byInteraction
        .process(
            () -> new InteractionMergeProcessor(json, finished),
            INTERACTION_PARTIALS_STORE,
            PENDING_TALLIES_STORE)
        .foreach((_, bytes) -> {
          LiveCounts live = json.readValue(bytes, LiveCounts.class);
          publisher.accept(live.snapshot(), live.since());
        });

    return builder.build();
  }

  private static final class ParticipantVoteProcessor
      implements Processor<String, byte[], String, byte[]> {
    private final JsonMapper json;
    private final Predicate<UUID> finished;
    private ProcessorContext<String, byte[]> context;
    private KeyValueStore<String, String> seenVotes;
    private KeyValueStore<String, String> participantVotes;
    private KeyValueStore<String, byte[]> partitionPartials;

    ParticipantVoteProcessor(JsonMapper json, Predicate<UUID> finished) {
      this.json = json;
      this.finished = finished;
    }

    @Override
    public void init(ProcessorContext<String, byte[]> context) {
      this.context = context;
      this.seenVotes = context.getStateStore(SEEN_VOTES_STORE);
      this.participantVotes = context.getStateStore(PARTICIPANT_VOTES_STORE);
      this.partitionPartials = context.getStateStore(PARTITION_PARTIALS_STORE);
      context.schedule(
          CLEANUP_INTERVAL, PunctuationType.WALL_CLOCK_TIME, _ -> deleteFinishedVotes());
    }

    private void deleteFinishedVotes() {
      int left = MAX_DELETES;
      try (KeyValueIterator<String, byte[]> interactions = partitionPartials.all()) {
        while (left > 0 && interactions.hasNext()) {
          String interactionKey = interactions.next().key;
          if (finished.test(UUID.fromString(interactionKey))) {
            left -= deleteVotes(seenVotes, interactionKey, left);
            left -= deleteVotes(participantVotes, interactionKey, left);
            if (left > 0) {
              partitionPartials.delete(interactionKey);
            }
          }
        }
      }
    }

    private static int deleteVotes(
        KeyValueStore<String, String> store, String interactionKey, int max) {
      if (max == 0) {
        return 0; // A scan copies every key it finds, even if none is used.
      }
      int deleted = 0;
      try (KeyValueIterator<String, String> votes =
          store.prefixScan(interactionKey + ":", Serdes.String().serializer())) {
        while (deleted < max && votes.hasNext()) {
          store.delete(votes.next().key);
          deleted++;
        }
      }
      return deleted;
    }

    @Override
    public void process(Record<String, byte[]> record) {
      Vote vote = VoteJson.read(json, record.value()).orElse(null);
      if (vote == null) {
        logger.warn("Skipped a record that isn't a vote: {}", context.recordMetadata());
        return;
      }
      String interactionKey = vote.interactionId().toString();
      String participantKey = interactionKey + ":" + vote.participantId();
      String voteKey = participantKey + ":" + vote.voteId();
      if (seenVotes.get(voteKey) != null) {
        return;
      }
      seenVotes.put(voteKey, "1");

      String previousChoice = participantVotes.get(participantKey);
      if (vote.choice().equals(previousChoice)) {
        return;
      }
      participantVotes.put(participantKey, vote.choice());

      byte[] existingBytes = partitionPartials.get(interactionKey);
      Map<String, Long> counts =
          existingBytes == null
              ? new HashMap<>()
              : new HashMap<>(json.readValue(existingBytes, CountsPayload.class).counts());

      counts.merge(vote.choice(), 1L, Long::sum);
      if (previousChoice != null) {
        counts.compute(
            previousChoice, (_, current) -> Math.max(0L, (current == null ? 0L : current) - 1L));
      }

      partitionPartials.put(interactionKey, json.writeValueAsBytes(new CountsPayload(counts)));

      int partition =
          context
              .recordMetadata()
              .map(RecordMetadata::partition)
              .orElseGet(() -> context.taskId().partition());
      byte[] partialBytes =
          json.writeValueAsBytes(new PartitionPartial(partition, counts, vote.receivedAt()));
      context.forward(record.withKey(interactionKey).withValue(partialBytes));
    }
  }

  private static final class InteractionMergeProcessor
      implements Processor<String, byte[], String, byte[]> {
    private final JsonMapper json;
    private final Predicate<UUID> finished;
    private ProcessorContext<String, byte[]> context;
    private KeyValueStore<String, byte[]> interactionPartials;

    /**
     * When the oldest vote that isn't in a published snapshot yet was received, by interaction. A
     * task that moves to another instance or starts again publishes these too.
     */
    private KeyValueStore<String, String> pendingTallies;

    InteractionMergeProcessor(JsonMapper json, Predicate<UUID> finished) {
      this.json = json;
      this.finished = finished;
    }

    @Override
    public void init(ProcessorContext<String, byte[]> context) {
      this.context = context;
      this.interactionPartials = context.getStateStore(INTERACTION_PARTIALS_STORE);
      this.pendingTallies = context.getStateStore(PENDING_TALLIES_STORE);
      context.schedule(PUBLISH_INTERVAL, PunctuationType.WALL_CLOCK_TIME, this::publishPending);
      context.schedule(
          CLEANUP_INTERVAL, PunctuationType.WALL_CLOCK_TIME, _ -> deleteFinishedCounts());
    }

    private void deleteFinishedCounts() {
      try (KeyValueIterator<String, byte[]> interactions = interactionPartials.all()) {
        while (interactions.hasNext()) {
          String interactionKey = interactions.next().key;
          if (finished.test(UUID.fromString(interactionKey))) {
            interactionPartials.delete(interactionKey);
            pendingTallies.delete(interactionKey);
          }
        }
      }
    }

    @Override
    public void process(Record<String, byte[]> record) {
      if (record.key() == null || record.value() == null) {
        return;
      }
      String interactionKey = record.key();
      PartitionPartial incoming = json.readValue(record.value(), PartitionPartial.class);

      byte[] existingBytes = interactionPartials.get(interactionKey);
      InteractionState existing =
          existingBytes == null
              ? new InteractionState(0L, Map.of())
              : json.readValue(existingBytes, InteractionState.class);

      Map<String, Map<String, Long>> byPartition = new HashMap<>(existing.byPartition());
      byPartition.put(Integer.toString(incoming.partition()), Map.copyOf(incoming.counts()));

      // Not once for each snapshot, or a repeated one could have other counts with the same number.
      long nextSeq = existing.seq() + 1L;
      interactionPartials.put(
          interactionKey, json.writeValueAsBytes(new InteractionState(nextSeq, byPartition)));

      String waitingSince = pendingTallies.get(interactionKey);
      if (waitingSince == null || incoming.since().isBefore(Instant.parse(waitingSince))) {
        pendingTallies.put(interactionKey, incoming.since().toString());
      }
    }

    private void publishPending(long now) {
      try (KeyValueIterator<String, String> pending = pendingTallies.all()) {
        while (pending.hasNext()) {
          KeyValue<String, String> next = pending.next();
          InteractionState state =
              json.readValue(interactionPartials.get(next.key), InteractionState.class);

          Map<String, Long> merged = new HashMap<>();
          for (Map<String, Long> partitionCounts : state.byPartition().values()) {
            for (Map.Entry<String, Long> entry : partitionCounts.entrySet()) {
              merged.merge(entry.getKey(), entry.getValue(), Long::sum);
            }
          }

          TallySnapshot snapshot =
              new TallySnapshot(UUID.fromString(next.key), state.seq(), merged);
          LiveCounts live = new LiveCounts(snapshot, Instant.parse(next.value));
          context.forward(new Record<>(next.key, json.writeValueAsBytes(live), now));
          pendingTallies.delete(next.key);
        }
      }
    }
  }

  private record CountsPayload(Map<String, Long> counts) {}

  /**
   * @param since when the oldest vote that these counts include for the first time was received
   */
  private record PartitionPartial(int partition, Map<String, Long> counts, Instant since) {}

  private record LiveCounts(TallySnapshot snapshot, Instant since) {}

  private record InteractionState(long seq, Map<String, Map<String, Long>> byPartition) {}
}
