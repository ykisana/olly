package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.KafkaTopics;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.OllyProperties.EventLogSettings.KafkaSettings;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.streams.CloseOptions;
import org.apache.kafka.streams.CloseOptions.GroupMembershipOperation;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Runs {@link VoteStreamsTopology} on {@code core} instances when {@code olly.event-log.type=kafka}
 * and publishes merged snapshots through {@link TallyPublisher}.
 */
@ConditionalOnRole(Role.CORE)
@ConditionalOnProperty(name = "olly.event-log.type", havingValue = "kafka")
@Component
class KafkaStreamsTallyRunner implements SmartLifecycle, ApplicationRunner {
  private static final Logger logger = LoggerFactory.getLogger(KafkaStreamsTallyRunner.class);

  /**
   * An instance runs without partitions until others have handed them over. One that still has none
   * after this long isn't needed.
   */
  private static final Duration LONGEST_HANDOVER = Duration.ofSeconds(10);

  private final String bootstrapServers;
  private final String votesTopic;
  private final String applicationId;
  private final short replicationFactor;
  private final KafkaTopics topics;
  private final TallyPublisher publisher;
  private final Predicate<UUID> finished;
  private final JsonMapper json;

  private volatile KafkaStreams streams;
  private volatile Path stateDir;

  @Autowired
  KafkaStreamsTallyRunner(
      OllyProperties olly,
      KafkaTopics topics,
      TallyPublisher publisher,
      FinishedInteractions finished,
      JsonMapper json) {
    this(olly.eventLog().kafka(), topics, publisher, finished, json);
  }

  KafkaStreamsTallyRunner(
      KafkaSettings kafka,
      KafkaTopics topics,
      TallyPublisher publisher,
      Predicate<UUID> finished,
      JsonMapper json) {
    this(
        kafka.bootstrapServers(),
        kafka.votesTopic(),
        kafka.consumerGroup() + "-vote-streams",
        kafka.replicationFactor(),
        topics,
        publisher,
        finished,
        json);
  }

  KafkaStreamsTallyRunner(
      String bootstrapServers,
      String votesTopic,
      String applicationId,
      short replicationFactor,
      KafkaTopics topics,
      TallyPublisher publisher,
      Predicate<UUID> finished,
      JsonMapper json) {
    this.bootstrapServers = bootstrapServers;
    this.votesTopic = votesTopic;
    this.applicationId = applicationId;
    this.replicationFactor = replicationFactor;
    this.topics = topics;
    this.publisher = publisher;
    this.finished = finished;
    this.json = json;
  }

  @Override
  public synchronized void start() {
    if (streams != null) {
      return;
    }
    topics.ensure(votesTopic);
    Path dir = createStateDir();
    this.stateDir = dir;

    Properties props = new Properties();
    props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
    props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, (int) replicationFactor);
    // Without it, a replaced thread counts some votes again from older counts, or skips them.
    props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
    props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
    props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0L);
    props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, LiveTally.PUBLISH_INTERVAL_MS);
    props.put(StreamsConfig.STATE_DIR_CONFIG, dir.toString());
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    // How long a stopped thread's partitions wait for another one.
    props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);
    // Finds out soon which broker took over from a dead one.
    props.put(ConsumerConfig.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, 2_000);
    props.put(StreamsConfig.producerPrefix(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG), 5_000);

    Topology topology =
        VoteStreamsTopology.build(votesTopic, json, this::publishFromStreams, finished);
    KafkaStreams kafkaStreams = new KafkaStreams(topology, props);
    // A new thread repeats what the failed one hadn't committed, so its snapshots are published.
    kafkaStreams.setUncaughtExceptionHandler(e -> {
      logger.warn("Couldn't update live counts; trying again", e);
      return StreamThreadExceptionResponse.REPLACE_THREAD;
    });
    kafkaStreams.start();
    this.streams = kafkaStreams;
  }

  /**
   * Waits until this instance counts its share of the votes. It isn't ready before that, so a
   * rollout keeps the old instances for as long as new ones can't count.
   */
  @Override
  public void run(ApplicationArguments arguments) throws InterruptedException {
    KafkaStreams current = streams;
    if (current != null) {
      awaitTasks(current, LONGEST_HANDOVER);
    }
  }

  static void awaitTasks(KafkaStreams streams, Duration longestHandover)
      throws InterruptedException {
    Instant idleSince = Instant.now();
    while (true) {
      if (!isCaughtUp(streams)) {
        idleSince = Instant.now();
      } else if ((hasTasks(streams) && isCaughtUp(streams))
          || !idleSince.plus(longestHandover).isAfter(Instant.now())) {
        return;
      }
      Thread.sleep(100);
    }
  }

  /** Whether it has restored the counts of the tasks it has. */
  private static boolean isCaughtUp(KafkaStreams streams) {
    return streams.state() == KafkaStreams.State.RUNNING;
  }

  private static boolean hasTasks(KafkaStreams streams) {
    return streams.metadataForLocalThreads().stream()
        .anyMatch(thread -> !thread.activeTasks().isEmpty());
  }

  /** Leaves the consumer group, so other instances take over the partitions at once. */
  @Override
  public synchronized void stop() {
    KafkaStreams current = this.streams;
    if (current == null) {
      return;
    }
    this.streams = null;
    boolean closed =
        current.close(
            CloseOptions.groupMembershipOperation(GroupMembershipOperation.LEAVE_GROUP)
                .withTimeout(Duration.ofSeconds(10)));
    if (closed) {
      deleteDirectory(stateDir);
    }
  }

  @Override
  public boolean isRunning() {
    KafkaStreams current = this.streams;
    return current != null && current.state().isRunningOrRebalancing();
  }

  private void publishFromStreams(TallySnapshot snapshot, Instant since) {
    publisher.publishLive(
        snapshot.interactionId(),
        TallySnapshot.OPENED_SEQ + snapshot.seq(),
        snapshot.counts(),
        since);
  }

  private static Path createStateDir() {
    try {
      return Files.createTempDirectory("olly-kstreams-");
    } catch (IOException e) {
      throw new IllegalStateException("Failed to create Kafka Streams state directory", e);
    }
  }

  private static void deleteDirectory(Path root) {
    try (Stream<Path> paths = Files.walk(root)) {
      paths
          .sorted(Comparator.reverseOrder())
          .forEach(path -> {
            try {
              Files.deleteIfExists(path);
            } catch (IOException ignored) {
              // Best-effort temp dir cleanup on shutdown.
            }
          });
    } catch (IOException ignored) {
      // Best-effort temp dir cleanup on shutdown.
    }
  }
}
