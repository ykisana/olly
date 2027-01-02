package io.github.ykisana.olly.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ykisana.olly.Ids;
import io.github.ykisana.olly.identity.TenantContext;
import io.github.ykisana.olly.session.Session;
import io.github.ykisana.olly.session.SessionKind;
import io.github.ykisana.olly.session.SessionService;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
@SpringBootTest(
    properties = {
      "olly.event-log.type=kafka",
      "olly.integration.kafka-topic=acme.olly-events",
      "olly.integration.allow-private-webhook-urls=true",
    })
class KafkaEventPublisherTests {
  @Container
  static final KafkaContainer KAFKA =
      new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.1"));

  @Autowired SessionService sessions;
  @Autowired WebhookService webhooks;
  @Autowired KafkaEventRepository events;
  @Autowired JdbcTemplate jdbc;

  @DynamicPropertySource
  static void kafka(DynamicPropertyRegistry registry) {
    registry.add("olly.event-log.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
  }

  @Test
  void sendsTheEventsOfWebhooksToKafkaToo() {
    webhooks.create("http://127.0.0.1:9/", null, List.of("*"));
    Session session = sessions.create(SessionKind.POLL);

    ConsumerRecord<String, String> sent = awaitEventOf(session.getId());

    assertThat(sent.value()).isEqualTo(webhookPayload(session.getId()));
    assertThat(
            new String(sent.headers().lastHeader("content-type").value(), StandardCharsets.UTF_8))
        .isEqualTo("application/cloudevents+json; charset=UTF-8");
  }

  @Test
  void keepsEventsThatKafkaDidNotTakeAndSendsOneBatchAtATime() {
    awaitEventOf(sessions.create(SessionKind.POLL).getId()); // So that the topic is there.
    await().until(() -> events.count() == 0);
    List<UUID> made = new ArrayList<>();
    KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
    try {
      for (int i = 0; i <= KafkaEventPublisher.BATCH_SIZE; i++) {
        made.add(sessions.create(SessionKind.POLL).getId());
      }
      await().until(() -> claimed() > 0);
      // Longer than the producer tries.
      await()
          .during(Duration.ofSeconds(17))
          .atMost(Duration.ofSeconds(20))
          .until(() -> claimed() <= KafkaEventPublisher.BATCH_SIZE);
      assertThat(events.count()).isEqualTo(made.size());
    } finally {
      KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
    }
    jdbc.update("UPDATE kafka_events SET next_attempt_at = created_at");

    made.forEach(KafkaEventPublisherTests::awaitEventOf);
    await().until(() -> events.count() == 0);
  }

  @Test
  void sendsAnEventAnotherInstanceClaimedOnlyAfterItsLease() {
    UUID session = Ids.newId();
    Instant leasedUntil = Instant.now().plusSeconds(4);
    events.save(
        new KafkaEvent(
            Ids.newId(),
            TenantContext.DEFAULT_TENANT_ID,
            "sessions/" + session,
            "{}",
            leasedUntil,
            null,
            null,
            null));

    assertThat(Instant.ofEpochMilli(awaitEventOf(session).timestamp()))
        .isAfterOrEqualTo(leasedUntil.truncatedTo(ChronoUnit.MILLIS));
  }

  private int claimed() {
    return jdbc.queryForObject(
        "SELECT count(*) FROM kafka_events WHERE version > 0", Integer.class);
  }

  private String webhookPayload(UUID session) {
    return jdbc.queryForObject(
        "SELECT payload FROM webhook_deliveries WHERE payload LIKE ?",
        String.class,
        "%sessions/" + session + "%");
  }

  private static ConsumerRecord<String, String> awaitEventOf(UUID session) {
    Map<String, Object> config =
        Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
            ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString(),
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    List<ConsumerRecord<String, String>> found = new ArrayList<>();
    try (KafkaConsumer<String, String> consumer =
        new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
      consumer.subscribe(List.of("acme.olly-events"));
      await()
          .atMost(Duration.ofSeconds(40))
          .until(() -> {
            consumer
                .poll(Duration.ofMillis(200))
                .forEach(record -> {
                  if (record.key().equals("sessions/" + session)) {
                    found.add(record);
                  }
                });
            return !found.isEmpty();
          });
    }
    return found.getFirst();
  }
}
