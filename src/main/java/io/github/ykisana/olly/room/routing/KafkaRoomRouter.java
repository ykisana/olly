package io.github.ykisana.olly.room.routing;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.KafkaCalls;
import io.github.ykisana.olly.KafkaTopics;
import io.github.ykisana.olly.OllyProperties.EventLogSettings.KafkaSettings;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.ReceiverContext;
import io.micrometer.observation.transport.SenderContext;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link RoomRouter} adapter backed by Apache Kafka. Keys commands by {@code roomId} so every
 * command for a room lands on the same partition, owned exclusively by one {@code core} instance in
 * the consumer group and processed serially in arrival order. Consumes only while it has a handler,
 * so that commands wait for an instance that can handle them.
 */
final class KafkaRoomRouter implements RoomRouter, AutoCloseable {
  private static final Logger logger = LoggerFactory.getLogger(KafkaRoomRouter.class);
  private static final Duration RESTART_DELAY = Duration.ofSeconds(1);
  private static final Duration REDELIVERY_DELAY = Duration.ofMillis(500);

  private final String bootstrapServers;
  private final String topic;
  private final String consumerGroup;
  private final KafkaTopics topics;
  private final ObservationRegistry observations;
  private final RoomHandlers handlers = new RoomHandlers();
  private final Object producerLock = new Object();
  private final Object consumerLock = new Object();
  private final AtomicBoolean closed = new AtomicBoolean(false);

  private volatile KafkaProducer<String, byte[]> producer;
  private Receiver receiver;

  KafkaRoomRouter(KafkaSettings settings, KafkaTopics topics, ObservationRegistry observations) {
    this(
        settings.bootstrapServers(),
        settings.roomInputsTopic(),
        settings.consumerGroup() + "-rooms",
        topics,
        observations);
  }

  KafkaRoomRouter(
      String bootstrapServers,
      String topic,
      String consumerGroup,
      KafkaTopics topics,
      ObservationRegistry observations) {
    this.bootstrapServers = bootstrapServers;
    this.topic = topic;
    this.consumerGroup = consumerGroup;
    this.topics = topics;
    this.observations = observations;
  }

  @Override
  public void route(UUID roomId, byte[] command) {
    Objects.requireNonNull(roomId, "roomId");
    Objects.requireNonNull(command, "command");
    if (closed.get()) {
      throw new IllegalStateException("KafkaRoomRouter is closed.");
    }
    byte[] copy = command.clone();
    ProducerRecord<String, byte[]> record = new ProducerRecord<>(topic, roomId.toString(), copy);
    SenderContext<Headers> context =
        new SenderContext<>(
            (headers, key, value) -> headers.add(key, value.getBytes(StandardCharsets.UTF_8)),
            Kind.PRODUCER);
    context.setCarrier(record.headers());
    Observation.createNotStarted("olly.rooms.send", () -> context, observations)
        .contextualName("send to core")
        .observe(() -> {
          KafkaCalls.get(producer().send(record), "route a command to room " + roomId);
        });
  }

  @Override
  public Subscription subscribe(BiConsumer<UUID, byte[]> handler) {
    Objects.requireNonNull(handler, "handler");
    // Outside the lock, so that closing doesn't wait for Kafka.
    topics.ensure(topic);
    Receiver current;
    synchronized (consumerLock) {
      if (closed.get()) {
        throw new IllegalStateException("KafkaRoomRouter is closed.");
      }
      handlers.add(handler);
      if (receiver == null) {
        receiver = new Receiver();
      }
      current = receiver;
    }
    current.awaitPartitions();
    return () -> unsubscribe(handler);
  }

  private void unsubscribe(BiConsumer<UUID, byte[]> handler) {
    synchronized (consumerLock) {
      if (receiver != null && handlers.hasOnly(handler)) {
        // Before the handler goes, so that no command is consumed without one.
        receiver.stop();
        receiver = null;
      }
      handlers.remove(handler);
    }
  }

  private KafkaProducer<String, byte[]> producer() {
    KafkaProducer<String, byte[]> current = this.producer;
    if (current != null) {
      return current;
    }
    // Outside the lock, so that requests waiting for Kafka don't also wait for each other.
    topics.ensure(topic);
    synchronized (producerLock) {
      if (this.producer == null) {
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
        this.producer = new KafkaProducer<>(props);
      }
      return this.producer;
    }
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    synchronized (consumerLock) {
      if (receiver != null) {
        receiver.stop();
        receiver = null;
      }
    }
    KafkaProducer<String, byte[]> currentProducer = this.producer;
    if (currentProducer != null) {
      currentProducer.close(Duration.ofSeconds(5));
    }
  }

  /** Delivers this instance's share of the commands to the handlers until it's stopped. */
  private final class Receiver {
    private final CountDownLatch assigned = new CountDownLatch(1);
    private final CountDownLatch stopping = new CountDownLatch(1);
    private final Thread thread =
        Thread.ofVirtual().name("kafka-room-router-" + topic).start(this::run);

    void awaitPartitions() {
      try {
        if (!assigned.await(15, TimeUnit.SECONDS)) {
          logger.debug(
              "KafkaRoomRouter consumer on topic {} did not receive partitions yet", topic);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    void stop() {
      stopping.countDown();
      try {
        thread.join(5_000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    private void run() {
      try {
        while (!isStopping()) {
          try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(consumerSettings())) {
            receive(consumer);
          } catch (RuntimeException e) {
            logger.warn("Receiving from topic {} failed; starting again soon", topic, e);
            pause(RESTART_DELAY);
          }
        }
      } finally {
        assigned.countDown();
      }
    }

    private void receive(KafkaConsumer<String, byte[]> consumer) {
      consumer.subscribe(
          List.of(topic),
          new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {}

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
              if (!partitions.isEmpty()) {
                assigned.countDown();
              }
            }
          });
      while (!isStopping()) {
        ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(100));
        if (records.isEmpty()) {
          continue;
        }
        boolean deliveredAll = true;
        for (TopicPartition partition : records.partitions()) {
          for (ConsumerRecord<String, byte[]> record : records.records(partition)) {
            if (isStopping() || !deliver(record)) {
              // Commits only what came before it, and keeps the partition's order.
              consumer.seek(partition, record.offset());
              deliveredAll = false;
              break;
            }
          }
        }
        try {
          consumer.commitSync();
        } catch (RuntimeException e) {
          logger.warn("Failed to commit offsets on topic {}; will retry on next poll", topic, e);
        }
        if (!deliveredAll) {
          pause(REDELIVERY_DELAY);
        }
      }
    }

    /** Returns whether the command is done with, rather than to be delivered again. */
    private boolean deliver(ConsumerRecord<String, byte[]> record) {
      UUID roomId = roomId(record);
      if (roomId == null || record.value() == null) {
        logger.warn(
            "Skipping a record without a room or a command at {}-{} offset {}",
            record.topic(),
            record.partition(),
            record.offset());
        return true;
      }
      try {
        observeReceiving(record).observe(() -> handlers.deliver(roomId, record.value()));
        return true;
      } catch (DependencyUnavailableException e) {
        logger.warn(
            "Can't handle a command for room {} yet; trying again soon: {}",
            roomId,
            e.getMessage());
        return false;
      }
    }

    /** Continues the trace of the instance that sent the command. */
    private Observation observeReceiving(ConsumerRecord<String, byte[]> record) {
      ReceiverContext<Headers> context =
          new ReceiverContext<>(
              (headers, key) -> {
                Header header = headers.lastHeader(key);
                return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
              },
              Kind.CONSUMER);
      context.setCarrier(record.headers());
      return Observation.createNotStarted("olly.rooms.process", () -> context, observations)
          .contextualName("process on core");
    }

    private static UUID roomId(ConsumerRecord<String, byte[]> record) {
      try {
        return record.key() == null ? null : UUID.fromString(record.key());
      } catch (IllegalArgumentException e) {
        return null;
      }
    }

    private boolean isStopping() {
      return stopping.getCount() == 0;
    }

    private void pause(Duration duration) {
      try {
        stopping.await(duration.toMillis(), TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        stopping.countDown();
        Thread.currentThread().interrupt();
      }
    }

    private Properties consumerSettings() {
      Properties props = new Properties();
      props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
      props.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroup);
      props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
      props.put(
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
      props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
      props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
      // How long the rooms of an instance that crashed wait for another one.
      props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);
      // Finds out soon which broker took over from a dead one.
      props.put(ConsumerConfig.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, 2_000);
      props.put(
          ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
          CooperativeStickyAssignor.class.getName());
      return props;
    }
  }
}
