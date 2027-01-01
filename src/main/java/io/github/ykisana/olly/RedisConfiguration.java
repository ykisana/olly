package io.github.ykisana.olly;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import java.time.Duration;
import java.util.regex.Pattern;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Provides a shared Lettuce {@link RedisClient} only when {@code olly.pubsub.type=redis}, so
 * standalone deployments start no Redis connections or I/O threads.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "olly.pubsub.type", havingValue = "redis")
class RedisConfiguration {
  private static final Duration COMMAND_TIMEOUT = Duration.ofSeconds(2);
  private static final Pattern TIMEOUT_PARAMETER =
      Pattern.compile("[?&;]timeout=", Pattern.CASE_INSENSITIVE);

  @Bean(destroyMethod = "shutdown")
  RedisClient redisClient(OllyProperties olly) {
    String configured = olly.pubsub().redis().uri();
    RedisURI uri = RedisURI.create(configured);
    if (!TIMEOUT_PARAMETER.matcher(configured).find()) {
      // The default of a minute would hold requests for longer than a proxy waits for them.
      uri.setTimeout(COMMAND_TIMEOUT);
    }
    return RedisClient.create(uri);
  }

  @Bean
  RedisHealthIndicator redisHealthIndicator(RedisClient redisClient) {
    return new RedisHealthIndicator(redisClient);
  }
}
