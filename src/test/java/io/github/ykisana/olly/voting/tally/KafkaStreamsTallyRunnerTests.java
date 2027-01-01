package io.github.ykisana.olly.voting.tally;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.KafkaTopics;
import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.voting.ingest.Vote;
import io.github.ykisana.olly.voting.ingest.VoteJson;
import io.github.ykisana.olly.voting.ingest.VoteWindows;
import io.lettuce.core.RedisClient;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.TaskMetadata;
import org.apache.kafka.streams.ThreadMetadata;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.json.JsonMapper;

@Testcontainers
class KafkaStreamsTallyRunnerTests {
  @Container
  static final KafkaContainer KAFKA =
      new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.1"));

  @Container
  static final GenericContainer<?> VALKEY =
      new GenericContainer<>(DockerImageName.parse("valkey/valkey:8-alpine"))
          .withExposedPorts(6379);

  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static RedisClient redisClient;

  @BeforeAll
  static void startRedis() {
    redisClient =
        RedisClient.create("redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
  }

  @AfterAll
  static void stopRedis() {
    if (redisClient != null) {
      redisClient.shutdown();
    }
  }

  @Test
  void mergesMultiPartitionVotesDeduplicatesRetriesAndPublishesToValkeyAndPubSub()
      throws Exception {
    String suffix = UUID.randomUUID().toString().substring(0, 8);
    String votesTopic = "streams.votes." + suffix;
    String appId = "streams-app-" + suffix;
    KafkaTopics topics = new KafkaTopics(KAFKA.getBootstrapServers(), 6, (short) 1);
    UUID interactionId = UUID.randomUUID();
    List<TallySnapshot> streamed = new CopyOnWriteArrayList<>();
    Map<String, Long> expected = Map.of("red", 16L, "blue", 14L, "green", 0L);

    AtomicBoolean failed = new AtomicBoolean();
    PubSub recordingPubSub =
        new PubSub() {
          @Override
          public void publish(String channel, byte[] payload) {
            if (channel.equals(TallySnapshot.channel(interactionId))) {
              TallySnapshot snapshot = JSON.readValue(payload, TallySnapshot.class);
              if (snapshot.counts().equals(expected) && failed.compareAndSet(false, true)) {
                throw new DependencyUnavailableException(
                    "one failure doesn't lose the last counts", null);
              }
              streamed.add(snapshot);
            }
          }

          @Override
          public Subscription subscribe(String channel, Consumer<byte[]> listener) {
            return () -> {};
          }
        };

    try (RedisTallyView tallyView = new RedisTallyView(redisClient, "kstreams-" + suffix, JSON);
        KafkaProducer<String, byte[]> producer = producer()) {
      SimpleMeterRegistry meters = new SimpleMeterRegistry();
      VoteWindows windows = mock(VoteWindows.class);
      when(windows.choices(interactionId)).thenReturn(Set.of("red", "blue", "green"));
      TallyPublisher publisher =
          new TallyPublisher(windows, tallyView, recordingPubSub, JSON, Clock.systemUTC(), meters);
      KafkaStreamsTallyRunner runner =
          new KafkaStreamsTallyRunner(
              KAFKA.getBootstrapServers(),
              votesTopic,
              appId,
              (short) 1,
              topics,
              publisher,
              _ -> false,
              JSON);
      runner.start();
      try {
        // 30 distinct participants spread across all 6 Kafka partitions: 12 red, 18 blue.
        List<UUID> blueVoters = new ArrayList<>();
        List<Vote> retries = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
          UUID participant = UUID.randomUUID();
          String choice = (i < 12) ? "red" : "blue";
          if ("blue".equals(choice)) {
            blueVoters.add(participant);
          }
          Vote vote =
              new Vote(
                  UUID.randomUUID(),
                  interactionId,
                  InteractionKind.POLL,
                  participant,
                  choice,
                  Instant.now());
          if (i < 5) {
            retries.add(vote);
          }
          send(producer, votesTopic, vote);
        }
        // Re-send 5 duplicate voteIds (must be ignored).
        for (Vote retry : retries) {
          send(producer, votesTopic, retry);
        }
        // 4 blue voters switch to red -> final: 16 red, 14 blue, 0 green.
        for (int i = 0; i < 4; i++) {
          send(
              producer,
              votesTopic,
              new Vote(
                  UUID.randomUUID(),
                  interactionId,
                  InteractionKind.POLL,
                  blueVoters.get(i),
                  "red",
                  Instant.now()));
        }
        producer.flush();

        await()
            .atMost(Duration.ofSeconds(30))
            .untilAsserted(() -> {
              assertThat(tallyView.latest(interactionId))
                  .hasValueSatisfying(snapshot -> {
                    assertThat(snapshot.seq()).isGreaterThanOrEqualTo(2L);
                    assertThat(snapshot.counts()).isEqualTo(expected);
                  });
              assertThat(streamed).isNotEmpty();
              assertThat(streamed.getLast().counts()).isEqualTo(expected);
            });
        assertThat(streamed.stream().sorted(Comparator.comparing(TallySnapshot::seq)))
            .extracting(KafkaStreamsTallyRunnerTests::total)
            .as("newer counts never have fewer votes")
            .isSorted();

        assertThat(meters.get("olly.tally.snapshots").counter().count()).isPositive();
      } finally {
        runner.stop();
      }
    }
  }

  @Test
  void stoppingLeavesTheGroupSoOthersTakeOverAtOnce() throws Exception {
    String suffix = UUID.randomUUID().toString().substring(0, 8);
    String appId = "streams-stop-" + suffix;
    KafkaTopics topics = new KafkaTopics(KAFKA.getBootstrapServers(), 6, (short) 1);
    KafkaStreamsTallyRunner runner =
        new KafkaStreamsTallyRunner(
            KAFKA.getBootstrapServers(),
            "streams.stop." + suffix,
            appId,
            (short) 1,
            topics,
            mock(TallyPublisher.class),
            _ -> false,
            JSON);
    try (Admin admin =
        Admin.create(
            Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
      runner.start();
      await()
          .atMost(Duration.ofSeconds(30))
          .ignoreExceptions()
          .untilAsserted(() -> assertThat(members(admin, appId)).hasSize(1));

      runner.stop();

      assertThat(members(admin, appId)).isEmpty();
    } finally {
      runner.stop();
    }
  }

  @Test
  void anInstanceIsReadyOnlyOnceItHasVotesToCount() throws Exception {
    String suffix = UUID.randomUUID().toString().substring(0, 8);
    String appId = "streams-ready-" + suffix;
    KafkaStreamsTallyRunner runner =
        new KafkaStreamsTallyRunner(
            KAFKA.getBootstrapServers(),
            "streams.ready." + suffix,
            appId,
            (short) 1,
            new KafkaTopics(KAFKA.getBootstrapServers(), 6, (short) 1),
            mock(TallyPublisher.class),
            _ -> false,
            JSON);
    try (Admin admin =
        Admin.create(
            Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
      runner.start();

      runner.run(null);

      assertThat(members(admin, appId))
          .singleElement()
          .satisfies(member -> assertThat(member.assignment().topicPartitions()).isNotEmpty());
    } finally {
      runner.stop();
    }
  }

  @Test
  void isNotReadyWhileOthersStillHoldItsPartitions() throws Exception {
    KafkaStreams streams = mock(KafkaStreams.class);
    ThreadMetadata thread = mock(ThreadMetadata.class);
    when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);
    when(streams.metadataForLocalThreads()).thenReturn(Set.of(thread));
    AtomicReference<Set<TaskMetadata>> tasks = new AtomicReference<>(Set.of());
    when(thread.activeTasks()).thenAnswer(_ -> tasks.get());

    CompletableFuture<Void> ready =
        CompletableFuture.runAsync(() -> awaitTasks(streams, Duration.ofMinutes(1)));

    assertThat(ready)
        .failsWithin(Duration.ofMillis(500))
        .withThrowableOfType(TimeoutException.class);
    tasks.set(Set.of(mock(TaskMetadata.class)));
    assertThat(ready).succeedsWithin(Duration.ofSeconds(5));
  }

  @Test
  void isReadyWithoutPartitionsWhenOthersHaveThemAll() throws Exception {
    KafkaStreams streams = mock(KafkaStreams.class);
    when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);

    assertThat(CompletableFuture.runAsync(() -> awaitTasks(streams, Duration.ofMillis(200))))
        .succeedsWithin(Duration.ofSeconds(5));
  }

  private static void awaitTasks(KafkaStreams streams, Duration longestHandover) {
    try {
      KafkaStreamsTallyRunner.awaitTasks(streams, longestHandover);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static Collection<MemberDescription> members(Admin admin, String group) throws Exception {
    return admin.describeConsumerGroups(List.of(group)).all().get().get(group).members();
  }

  private static long total(TallySnapshot snapshot) {
    return snapshot.counts().values().stream().mapToLong(Long::longValue).sum();
  }

  private static KafkaProducer<String, byte[]> producer() {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    props.put(ProducerConfig.ACKS_CONFIG, "all");
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    return new KafkaProducer<>(props);
  }

  private static void send(KafkaProducer<String, byte[]> producer, String topic, Vote vote)
      throws Exception {
    producer
        .send(
            new ProducerRecord<>(
                topic, vote.participantId().toString(), VoteJson.write(JSON, vote)))
        .get();
  }
}
