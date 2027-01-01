package io.github.ykisana.olly;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class RedisConfigurationTests {
  private final ApplicationContextRunner runner =
      new ApplicationContextRunner().withUserConfiguration(Config.class, RedisConfiguration.class);

  @Test
  void skipsRedisClientWhenPubSubIsInMemory() {
    runner.run(context -> {
      assertThat(context).doesNotHaveBean(RedisClient.class);
      assertThat(context).doesNotHaveBean(RedisHealthIndicator.class);
    });
  }

  @Test
  void createsRedisClientWhenPubSubIsRedis() {
    runner
        .withPropertyValues(
            "olly.pubsub.type=redis", "olly.pubsub.redis.uri=redis://127.0.0.1:6379")
        .run(context -> {
          assertThat(context).hasSingleBean(RedisClient.class);
          assertThat(context).hasSingleBean(RedisHealthIndicator.class);
        });
  }

  @Test
  void givesUpWithinSecondsOnAServerThatDoesNotAnswer() throws IOException {
    try (ServerSocket silent = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      runner
          .withPropertyValues(
              "olly.pubsub.type=redis",
              "olly.pubsub.redis.uri=redis://127.0.0.1:" + silent.getLocalPort())
          .run(context -> {
            RedisClient client = context.getBean(RedisClient.class);
            assertTimeoutPreemptively(
                Duration.ofSeconds(15),
                () -> assertThatThrownBy(client::connect).isInstanceOf(RedisException.class));
          });
    }
  }

  @Configuration(proxyBeanMethods = false)
  @EnableConfigurationProperties(OllyProperties.class)
  static class Config {}
}
