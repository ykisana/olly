package io.github.ykisana.olly.integration;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.KafkaCalls;
import io.github.ykisana.olly.KafkaTopics;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Sends CloudEvents to Kafka at least once. An instance claims events by moving their next attempt
 * past the time that sending can take, and deletes them once Kafka has them, so any instance sends
 * them again if this one stops or Kafka refuses them.
 */
@ConditionalOnRole(Role.CORE)
@ConditionalOnExpression("!'${olly.integration.kafka-topic:}'.isBlank()")
@Component
class KafkaEventPublisher {
  private static final Logger logger = LoggerFactory.getLogger(KafkaEventPublisher.class);
  private static final byte[] CONTENT_TYPE =
      (CloudEvent.MEDIA_TYPE + "; charset=UTF-8").getBytes(StandardCharsets.UTF_8);

  /** Few, because the result of a big quiz can have megabytes. */
  static final int BATCH_SIZE = 5;

  /** If sending a batch takes longer than this, other instances may send its events too. */
  private static final Duration LEASE = Duration.ofMinutes(1);

  private final KafkaEventRepository events;
  private final TransactionTemplate transactions;
  private final KafkaTopics topics;
  private final String topic;
  private final String bootstrapServers;
  private final Clock clock;
  private Producer<String, String> producer;
  private boolean closed;
  private final AtomicBoolean running = new AtomicBoolean();
  private boolean failed;

  KafkaEventPublisher(
      KafkaEventRepository events,
      TransactionTemplate transactions,
      KafkaTopics topics,
      OllyProperties olly,
      Clock clock) {
    this.events = events;
    this.transactions = transactions;
    this.topics = topics;
    this.topic = olly.integration().kafkaTopic();
    this.bootstrapServers = olly.eventLog().kafka().bootstrapServers();
    this.clock = clock;
  }

  /**
   * A cron task gets a new thread each time, while one with a fixed delay would hold up the others.
   */
  @Scheduled(cron = "* * * * * *")
  void sendDue() {
    if (!running.compareAndSet(false, true)) {
      return;
    }
    try {
      if (failed) {
        topics.ensureAgain(topic);
      } else {
        topics.ensure(topic);
      }
      failed = false;
      List<KafkaEvent> claimed;
      do {
        claimed = claimDue();
        send(claimed);
      } while (claimed.size() == BATCH_SIZE);
    } catch (RuntimeException e) {
      failed = true;
      logger.warn("Couldn't send events to Kafka's topic {}; trying again", topic, e);
    } finally {
      running.set(false);
    }
  }

  private List<KafkaEvent> claimDue() {
    return transactions.execute(_ -> {
      Instant now = clock.instant();
      List<KafkaEvent> due =
          events.lockDue(now, BATCH_SIZE).stream()
              .map(event -> event.leasedUntil(now.plus(LEASE)))
              .toList();
      events.saveAll(due);
      return due;
    });
  }

  private void send(List<KafkaEvent> claimed) {
    Map<KafkaEvent, Future<RecordMetadata>> sending = new LinkedHashMap<>();
    for (KafkaEvent event : claimed) {
      ProducerRecord<String, String> record =
          new ProducerRecord<>(topic, event.subject(), event.payload());
      record.headers().add("content-type", CONTENT_TYPE);
      Future<RecordMetadata> sent = producer().send(record);
      sending.put(event, sent);
      if (sent.state() == Future.State.FAILED && !isTooLarge(sent.exceptionNow())) {
        // Each of the others could take just as long to fail.
        break;
      }
    }
    List<UUID> done = new ArrayList<>();
    RuntimeException failure = null;
    for (Map.Entry<KafkaEvent, Future<RecordMetadata>> sent : sending.entrySet()) {
      KafkaEvent event = sent.getKey();
      try {
        KafkaCalls.get(sent.getValue(), "send event " + event.id());
        done.add(event.id());
      } catch (RuntimeException e) {
        if (isTooLarge(e.getCause())) {
          logger.error(
              "Left out event {} of {}, because it's larger than topic {}'s max.message.bytes or"
                  + " 32 MiB.",
              event.id(),
              event.subject(),
              topic,
              e.getCause());
          done.add(event.id());
        } else {
          failure = e;
        }
      }
    }
    events.deleteAllById(done);
    if (failure != null) {
      throw failure;
    }
  }

  private static boolean isTooLarge(Throwable failure) {
    return failure instanceof RecordTooLargeException;
  }

  private synchronized Producer<String, String> producer() {
    if (closed) {
      throw new IllegalStateException("Olly is stopping.");
    }
    if (producer == null) {
      producer =
          new KafkaProducer<>(
              Map.of(
                  ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                  ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000,
                  ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000,
                  ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15_000,
                  // Leaves the limit to the topic.
                  ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 32 * 1024 * 1024),
              new StringSerializer(),
              new StringSerializer());
    }
    return producer;
  }

  @PreDestroy
  synchronized void close() {
    closed = true;
    if (producer != null) {
      producer.close(Duration.ofSeconds(5));
    }
  }
}
