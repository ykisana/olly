package io.github.ykisana.olly.voting.ingest;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.KafkaCalls;
import io.github.ykisana.olly.KafkaTopics;
import io.github.ykisana.olly.OllyProperties.EventLogSettings.KafkaSettings;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * {@link VoteLog} adapter backed by Apache Kafka. Keys records by {@code participantId} with
 * idempotent {@code acks=all} producers so each participant's votes stay strictly ordered. An
 * interaction's votes start at the topic's end offsets when it opened, and replaying them reads
 * every partition from there. Connections are made lazily, so split-role nodes only open what they
 * use.
 */
final class KafkaVoteLog implements VoteLog, AutoCloseable {
  private static final Logger logger = LoggerFactory.getLogger(KafkaVoteLog.class);

  /** Short, because an interaction opens in a database transaction that waits for it. */
  private static final Duration ADMIN_TIMEOUT = Duration.ofSeconds(5);

  private static final Duration POLL_TIMEOUT = Duration.ofSeconds(1);
  private static final Duration STALLED_AFTER = Duration.ofSeconds(30);

  private final String bootstrapServers;
  private final String topic;
  private final KafkaTopics topics;
  private final JsonMapper json;
  private final ObservationRegistry observations;
  private final Object producerLock = new Object();
  private final Object adminLock = new Object();

  private volatile KafkaProducer<String, byte[]> producer;
  private volatile Admin admin;
  private volatile boolean closed;

  KafkaVoteLog(
      KafkaSettings settings,
      KafkaTopics topics,
      JsonMapper json,
      ObservationRegistry observations) {
    this(settings.bootstrapServers(), settings.votesTopic(), topics, json, observations);
  }

  KafkaVoteLog(
      String bootstrapServers,
      String topic,
      KafkaTopics topics,
      JsonMapper json,
      ObservationRegistry observations) {
    this.bootstrapServers = bootstrapServers;
    this.topic = topic;
    this.topics = topics;
    this.json = json;
    this.observations = observations;
  }

  @Override
  public String open(UUID interactionId) {
    TopicDescription current = describeTopic();
    Map<TopicPartition, Long> ends = endOffsets(current.partitions().size());
    List<Long> offsets =
        IntStream.range(0, ends.size())
            .mapToObj(partition -> ends.get(new TopicPartition(topic, partition)))
            .toList();
    return json.writeValueAsString(new Start(current.topicId().toString(), offsets));
  }

  @Override
  public void append(Vote vote) {
    Objects.requireNonNull(vote, "vote");
    byte[] payload = VoteJson.write(json, vote);
    ProducerRecord<String, byte[]> record =
        new ProducerRecord<>(topic, vote.participantId().toString(), payload);
    Observation.createNotStarted("olly.votes.append", observations)
        .contextualName("append vote")
        .observe(() -> {
          KafkaCalls.get(producer().send(record), "append vote " + vote.voteId());
        });
  }

  @Override
  public void replay(UUID interactionId, String start, Consumer<Vote> votes) {
    Start from = readStart(interactionId, start);
    requireSameTopic(interactionId, from);
    Map<TopicPartition, Long> ends = endOffsets(from.offsets().size());
    try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(replayProperties())) {
      consumer.assign(ends.keySet());
      ends.forEach((partition, end) -> {
        long offset = from.offsets().get(partition.partition());
        if (end < offset) {
          throw new VotesLostException(interactionId, partition + " was truncated.");
        }
        consumer.seek(partition, offset);
      });
      readToEnd(
          consumer,
          ends,
          record -> {
            Optional<Vote> vote = VoteJson.read(json, record.value());
            if (vote.isEmpty()) {
              logger.warn(
                  "Skipped offset {} of {}-{}, which isn't a vote",
                  record.offset(),
                  record.topic(),
                  record.partition());
            }
            vote.filter(v -> v.interactionId().equals(interactionId)).ifPresent(votes);
          });
    } catch (OffsetOutOfRangeException e) {
      throw new VotesLostException(interactionId, "topic " + topic + " no longer has them.");
    }
    // The topic may have changed while it was read.
    requireSameTopic(interactionId, from);
  }

  private void requireSameTopic(UUID interactionId, Start from) {
    TopicDescription current = describeTopic();
    if (!current.topicId().toString().equals(from.topicId())) {
      throw new VotesLostException(interactionId, "topic " + topic + " was replaced.");
    }
    if (current.partitions().size() != from.offsets().size()) {
      throw new VotesLostException(
          interactionId, "topic " + topic + " was repartitioned, so votes are out of order.");
    }
  }

  /** Does nothing: the topic's retention deletes votes. */
  @Override
  public void release(UUID interactionId) {}

  private static void readToEnd(
      KafkaConsumer<byte[], byte[]> consumer,
      Map<TopicPartition, Long> ends,
      Consumer<ConsumerRecord<byte[], byte[]>> records) {
    Set<TopicPartition> unread = new HashSet<>(ends.keySet());
    long lastProgress = System.nanoTime();
    while (true) {
      unread.removeIf(partition -> {
        boolean read = consumer.position(partition) >= ends.get(partition);
        if (read) {
          consumer.pause(Set.of(partition));
        }
        return read;
      });
      if (unread.isEmpty()) {
        return;
      }
      ConsumerRecords<byte[], byte[]> polled = consumer.poll(POLL_TIMEOUT);
      if (!polled.isEmpty()) {
        lastProgress = System.nanoTime();
        polled.forEach(records);
      } else if (System.nanoTime() - lastProgress > STALLED_AFTER.toNanos()) {
        throw new IllegalStateException("Reading votes from " + unread + " stalled.");
      }
    }
  }

  private Start readStart(UUID interactionId, String start) {
    try {
      return json.readValue(start, Start.class);
    } catch (JacksonException e) {
      throw new VotesLostException(interactionId, "it was opened with another vote log.");
    }
  }

  /** Creates the topic if it's missing. A new topic takes a moment to reach every broker. */
  private TopicDescription describeTopic() {
    long startedAt = System.nanoTime();
    while (true) {
      try {
        return KafkaCalls.get(
            admin().describeTopics(List.of(topic)).topicNameValues().get(topic),
            "describe " + topic);
      } catch (DependencyUnavailableException e) {
        if (!(e.getCause() instanceof UnknownTopicOrPartitionException)
            || System.nanoTime() - startedAt > ADMIN_TIMEOUT.toNanos()) {
          throw e;
        }
        topics.ensureAgain(topic);
        LockSupport.parkNanos(Duration.ofMillis(100).toNanos());
      }
    }
  }

  private Map<TopicPartition, Long> endOffsets(int partitions) {
    Map<TopicPartition, OffsetSpec> latest =
        IntStream.range(0, partitions)
            .mapToObj(partition -> new TopicPartition(topic, partition))
            .collect(Collectors.toMap(Function.identity(), _ -> OffsetSpec.latest()));
    KafkaFuture<Map<TopicPartition, ListOffsetsResultInfo>> offsets =
        admin().listOffsets(latest).all();
    Map<TopicPartition, Long> ends = new HashMap<>();
    KafkaCalls.get(offsets, "list offsets of " + topic)
        .forEach((partition, info) -> ends.put(partition, info.offset()));
    return ends;
  }

  private KafkaProducer<String, byte[]> producer() {
    KafkaProducer<String, byte[]> current = producer;
    if (current != null) {
      return current;
    }
    // Outside the lock, so that requests waiting for Kafka don't also wait for each other.
    topics.ensure(topic);
    synchronized (producerLock) {
      requireNotClosed();
      if (producer == null) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        // Gives up soon on a dead broker. Sending again is safe, because the producer is
        // idempotent.
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        props.put(ProducerConfig.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, 2_000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        producer = new KafkaProducer<>(props);
      }
      return producer;
    }
  }

  private Admin admin() {
    synchronized (adminLock) {
      requireNotClosed();
      if (admin == null) {
        int timeoutMs = Math.toIntExact(ADMIN_TIMEOUT.toMillis());
        admin =
            Admin.create(
                Map.of(
                    AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                    AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, timeoutMs / 2,
                    AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, timeoutMs));
      }
      return admin;
    }
  }

  private void requireNotClosed() {
    if (closed) {
      throw new IllegalStateException("KafkaVoteLog is closed.");
    }
  }

  private Properties replayProperties() {
    Properties props = new Properties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    props.put(
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    // Finds out soon which broker took over from a dead one.
    props.put(ConsumerConfig.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, 2_000);
    return props;
  }

  @Override
  public void close() {
    closed = true;
    synchronized (producerLock) {
      if (producer != null) {
        producer.close(Duration.ofSeconds(5));
      }
    }
    synchronized (adminLock) {
      if (admin != null) {
        admin.close(Duration.ofSeconds(5));
      }
    }
  }

  /** The topic and its end offset per partition when an interaction opened. */
  private record Start(String topicId, List<Long> offsets) {}
}
