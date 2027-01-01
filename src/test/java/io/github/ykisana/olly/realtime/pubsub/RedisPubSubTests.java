package io.github.ykisana.olly.realtime.pubsub;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.lettuce.core.KillArgs;
import io.lettuce.core.RedisChannelHandler;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisConnectionStateAdapter;
import io.lettuce.core.RedisURI;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.Delay;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
class RedisPubSubTests extends PubSubContract {
  @Container
  static final GenericContainer<?> VALKEY =
      new GenericContainer<>(DockerImageName.parse("valkey/valkey:8-alpine"))
          .withExposedPorts(6379);

  private static RedisClient client;
  private RedisPubSub current;

  @BeforeAll
  static void startClient() {
    client = RedisClient.create("redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
  }

  @AfterAll
  static void stopClient() {
    if (client != null) {
      client.shutdown();
    }
  }

  @Override
  protected PubSub createPubSub() {
    current = new RedisPubSub(client, "test-" + UUID.randomUUID().toString().substring(0, 8));
    return current;
  }

  @AfterEach
  void tearDown() {
    if (current != null) {
      current.close();
      current = null;
    }
  }

  @Test
  void subscribesAgainAfterAnAttemptThatTimedOut() {
    RedisURI impatient = RedisURI.create(VALKEY.getHost(), VALKEY.getMappedPort(6379));
    impatient.setTimeout(Duration.ofMillis(500));
    RedisClient impatientClient = RedisClient.create(impatient);
    List<String> received = new CopyOnWriteArrayList<>();
    Consumer<byte[]> listener = bytes -> received.add(new String(bytes, UTF_8));
    try (RedisPubSub pubSub = new RedisPubSub(impatientClient, "outage");
        var server = client.connect()) {
      VALKEY.getDockerClient().pauseContainerCmd(VALKEY.getContainerId()).exec();
      try {
        assertThatThrownBy(() -> pubSub.subscribe("updates", listener))
            .isInstanceOf(DependencyUnavailableException.class);
      } finally {
        VALKEY.getDockerClient().unpauseContainerCmd(VALKEY.getContainerId()).exec();
      }
      // Waits until the server has handled everything sent before it.
      pubSub.subscribe("other", listener);
      assertThat(server.sync().pubsubShardNumsub("outage:ch:updates"))
          .containsEntry("outage:ch:updates", 0L);

      pubSub.subscribe("updates", listener);
      pubSub.publish("updates", "hello".getBytes(UTF_8));

      await().untilAsserted(() -> assertThat(received).containsExactly("hello"));
    } finally {
      impatientClient.shutdown();
    }
  }

  @Test
  void leavesAChannelWhoseLastListenerWentWhileDisconnected() throws Exception {
    ClientResources slowToReconnect =
        ClientResources.builder().reconnectDelay(Delay.constant(Duration.ofSeconds(1))).build();
    RedisClient reconnecting =
        RedisClient.create(
            slowToReconnect, RedisURI.create(VALKEY.getHost(), VALKEY.getMappedPort(6379)));
    CountDownLatch disconnected = new CountDownLatch(1);
    reconnecting.addListener(
        new RedisConnectionStateAdapter() {
          @Override
          public void onRedisDisconnected(RedisChannelHandler<?, ?> connection) {
            disconnected.countDown();
          }
        });
    try (RedisPubSub pubSub = new RedisPubSub(reconnecting, "reconnect");
        var server = client.connect()) {
      pubSub.subscribe("kept", _ -> {});
      PubSub.Subscription left = pubSub.subscribe("left", _ -> {});

      server.sync().clientKill(KillArgs.Builder.typePubsub());
      assertThat(disconnected.await(10, TimeUnit.SECONDS)).isTrue();
      left.close();

      await()
          .untilAsserted(() ->
              assertThat(server.sync().pubsubShardNumsub("reconnect:ch:kept", "reconnect:ch:left"))
                  .containsEntry("reconnect:ch:kept", 1L)
                  .containsEntry("reconnect:ch:left", 0L));
    } finally {
      reconnecting.shutdown();
      slowToReconnect.shutdown();
    }
  }

  @Test
  void leavingDoesNotWaitForTheServer() {
    PubSub pubSub = createPubSub();
    PubSub.Subscription subscription = pubSub.subscribe("updates", _ -> {});
    VALKEY.getDockerClient().pauseContainerCmd(VALKEY.getContainerId()).exec();
    try {
      assertThat(CompletableFuture.runAsync(subscription::close))
          .succeedsWithin(Duration.ofSeconds(5));
    } finally {
      VALKEY.getDockerClient().unpauseContainerCmd(VALKEY.getContainerId()).exec();
    }
  }

  @Test
  void fansOutAcrossSeparateInstancesSharingValkey() {
    String prefix = "cluster-" + UUID.randomUUID().toString().substring(0, 8);
    List<String> receivedOnGateway = new CopyOnWriteArrayList<>();

    try (RedisPubSub core = new RedisPubSub(client, prefix);
        RedisPubSub gateway = new RedisPubSub(client, prefix)) {
      gateway.subscribe(
          "interactions/42/tally", bytes -> receivedOnGateway.add(new String(bytes, UTF_8)));

      core.publish("interactions/42/tally", "{\"seq\":1}".getBytes(UTF_8));

      await().untilAsserted(() -> assertThat(receivedOnGateway).containsExactly("{\"seq\":1}"));
    }
  }
}
