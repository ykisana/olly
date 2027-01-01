package io.github.ykisana.olly;

import io.github.ykisana.olly.OllyProperties.EventLogSettings.KafkaSettings;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;

/**
 * Lazily ensures Olly Kafka topics exist with the configured partition count and replication factor
 * before producers or consumers connect.
 */
public class KafkaTopics {
  private final String bootstrapServers;
  private final int partitions;
  private final short replicationFactor;

  /** The attempt to create each topic, which concurrent callers share. Failed ones are removed. */
  private final Map<String, CompletableFuture<Void>> attempts = new ConcurrentHashMap<>();

  public KafkaTopics(KafkaSettings settings) {
    this(settings.bootstrapServers(), settings.partitions(), settings.replicationFactor());
  }

  public KafkaTopics(String bootstrapServers, int partitions, short replicationFactor) {
    this.bootstrapServers = bootstrapServers;
    this.partitions = partitions;
    this.replicationFactor = replicationFactor;
  }

  public void ensure(String topicName) {
    CompletableFuture<Void> attempt = new CompletableFuture<>();
    CompletableFuture<Void> running = attempts.putIfAbsent(topicName, attempt);
    if (running != null) {
      join(running);
      return;
    }
    try {
      ensure(bootstrapServers, topicName, partitions, replicationFactor);
      attempt.complete(null);
    } catch (RuntimeException | Error e) {
      attempts.remove(topicName, attempt);
      attempt.completeExceptionally(e);
      throw e;
    }
  }

  /** Creates the topic even if this instance already did, because it may have been deleted. */
  public void ensureAgain(String topicName) {
    attempts.computeIfPresent(topicName, (_, attempt) -> attempt.isDone() ? null : attempt);
    ensure(topicName);
  }

  private static void join(CompletableFuture<Void> attempt) {
    try {
      attempt.join();
    } catch (CompletionException e) {
      throw e.getCause() instanceof RuntimeException failure ? failure : e;
    }
  }

  public static void ensure(
      String bootstrapServers, String topicName, int partitions, short replicationFactor) {
    Map<String, Object> config =
        Map.of(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
            AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 15_000,
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 30_000);
    try (AdminClient admin = AdminClient.create(config)) {
      NewTopic topic = new NewTopic(topicName, partitions, replicationFactor);
      KafkaCalls.get(admin.createTopics(List.of(topic)).all(), "create topic " + topicName);
    } catch (IllegalStateException e) {
      if (!(e.getCause() instanceof TopicExistsException)) {
        throw e;
      }
    }
  }
}
