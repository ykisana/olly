package io.github.ykisana.olly.voting.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.KafkaTopics;
import io.micrometer.observation.ObservationRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.json.JsonMapper;

@Testcontainers
class KafkaVoteLogTests extends VoteLogContract {
  private static final int PARTITIONS = 6;

  @Container
  static final KafkaContainer KAFKA =
      new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.1"));

  private final String topic = "votes-" + UUID.randomUUID();
  private KafkaVoteLog kafka;
  private Admin admin;

  @Override
  protected VoteLog createVoteLog() {
    KafkaTopics topics = new KafkaTopics(KAFKA.getBootstrapServers(), PARTITIONS, (short) 1);
    kafka =
        new KafkaVoteLog(
            KAFKA.getBootstrapServers(),
            topic,
            topics,
            JsonMapper.builder().build(),
            ObservationRegistry.NOOP);
    return kafka;
  }

  @BeforeEach
  void connect() {
    admin =
        Admin.create(
            Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
  }

  @AfterEach
  void disconnect() {
    admin.close();
    kafka.close();
  }

  @Test
  void losesVotesDeletedFromTheTopicButNotLaterOnes() throws Exception {
    UUID deleted = UUID.randomUUID();
    String deletedStart = kafka.open(deleted);
    for (int i = 0; i < 20; i++) {
      kafka.append(vote(deleted, UUID.randomUUID(), "1"));
    }
    UUID kept = UUID.randomUUID();
    String keptStart = kafka.open(kept);

    admin
        .deleteRecords(
            IntStream.range(0, PARTITIONS)
                .mapToObj(partition -> new TopicPartition(topic, partition))
                .collect(
                    Collectors.toMap(
                        partition -> partition, _ -> RecordsToDelete.beforeOffset(-1))))
        .all()
        .get(10, TimeUnit.SECONDS);
    Vote vote = vote(kept, UUID.randomUUID(), "1");
    kafka.append(vote);

    assertThatThrownBy(() -> replay(deleted, deletedStart)).isInstanceOf(VotesLostException.class);
    assertThat(replay(kept, keptStart)).containsExactly(vote);
  }

  @Test
  void losesVotesOfATopicReplacedBeforeTheReplay() {
    UUID interaction = UUID.randomUUID();
    String start = kafka.open(interaction);
    kafka.append(vote(interaction, UUID.randomUUID(), "1"));

    replaceTopic();

    assertThatThrownBy(() -> replay(interaction, start)).isInstanceOf(VotesLostException.class);
  }

  @Test
  void losesVotesOfATopicReplacedDuringTheReplay() {
    UUID interaction = UUID.randomUUID();
    String start = kafka.open(interaction);
    kafka.append(vote(interaction, UUID.randomUUID(), "1"));

    assertThatThrownBy(() -> kafka.replay(interaction, start, _ -> replaceTopic()))
        .isInstanceOf(VotesLostException.class);
  }

  @Test
  void opensInteractionsAfterTheTopicIsDeleted() throws Exception {
    kafka.open(UUID.randomUUID());
    admin.deleteTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
    await().until(() -> !admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(topic));

    UUID interaction = UUID.randomUUID();
    String start = kafka.open(interaction);
    Vote vote = vote(interaction, UUID.randomUUID(), "1");
    kafka.append(vote);

    assertThat(replay(interaction, start)).containsExactly(vote);
  }

  @Test
  void saysThatKafkaIsUnavailableUntilItAnswersAgain() {
    kafka.open(UUID.randomUUID());
    KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
    try {
      assertThatThrownBy(() -> kafka.open(UUID.randomUUID()))
          .isInstanceOf(DependencyUnavailableException.class);
    } finally {
      KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
    }

    UUID interaction = UUID.randomUUID();
    String start = kafka.open(interaction);
    Vote vote = vote(interaction, UUID.randomUUID(), "1");
    kafka.append(vote);

    assertThat(replay(interaction, start)).containsExactly(vote);
  }

  @Test
  void replaysTheVotesAroundARecordThatIsNotOne() throws Exception {
    UUID interaction = UUID.randomUUID();
    String start = kafka.open(interaction);
    Map<String, Object> config =
        Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
    try (KafkaProducer<String, String> other =
        new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
      for (int partition = 0; partition < PARTITIONS; partition++) {
        other
            .send(new ProducerRecord<>(topic, partition, "key", "not a vote"))
            .get(10, TimeUnit.SECONDS);
      }
    }
    Vote vote = vote(interaction, UUID.randomUUID(), "1");
    kafka.append(vote);

    assertThat(replay(interaction, start)).containsExactly(vote);
  }

  @Test
  void firstVotesOfAnOutageShareOneAttemptToReachKafka() throws Exception {
    long before = adminClients();
    try (ExecutorService voters = Executors.newVirtualThreadPerTaskExecutor()) {
      List<Future<?>> votes = new ArrayList<>();
      KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
      try {
        for (int i = 0; i < 20; i++) {
          votes.add(
              voters.submit(() -> kafka.append(vote(UUID.randomUUID(), UUID.randomUUID(), "1"))));
        }
        await().until(() -> adminClients() > before);
        await().during(Duration.ofSeconds(1)).until(() -> adminClients() == before + 1);
      } finally {
        KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
      }
      for (Future<?> vote : votes) {
        vote.get(30, TimeUnit.SECONDS);
      }
    }
  }

  private static long adminClients() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(thread -> thread.getName().startsWith("kafka-admin-client-thread"))
        .count();
  }

  @Test
  void doesNotCallAVoteKafkaWillNeverTakeTemporary() {
    Vote tooLarge = vote(UUID.randomUUID(), UUID.randomUUID(), "x".repeat(2_000_000));

    assertThatThrownBy(() -> kafka.append(tooLarge)).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void losesTheOrderOfVotesWhenTheTopicIsRepartitioned() throws Exception {
    UUID interaction = UUID.randomUUID();
    String start = kafka.open(interaction);

    admin
        .createPartitions(Map.of(topic, NewPartitions.increaseTo(PARTITIONS + 1)))
        .all()
        .get(10, TimeUnit.SECONDS);

    await()
        .untilAsserted(() ->
            assertThatThrownBy(() -> replay(interaction, start))
                .isInstanceOf(VotesLostException.class));
  }

  private void replaceTopic() {
    admin.deleteTopics(List.of(topic));
    AtomicReference<Uuid> replacement = new AtomicReference<>();
    await()
        .ignoreExceptions()
        .untilAsserted(() -> {
          CreateTopicsResult created =
              admin.createTopics(List.of(new NewTopic(topic, PARTITIONS, (short) 1)));
          replacement.set(created.topicId(topic).get(10, TimeUnit.SECONDS));
        });
    await()
        .ignoreExceptions()
        .until(() ->
            admin
                .describeTopics(List.of(topic))
                .topicNameValues()
                .get(topic)
                .get(10, TimeUnit.SECONDS)
                .topicId()
                .equals(replacement.get()));
  }
}
