package io.github.ykisana.olly.identity;

import io.github.ykisana.olly.OllyProperties;
import io.lettuce.core.RedisClient;
import java.time.Clock;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
class WsTicketConfiguration {
  @Bean
  WsTicketStore wsTicketStore(
      OllyProperties ollyProperties,
      ObjectProvider<RedisClient> redisClient,
      JsonMapper json,
      Clock clock) {
    return switch (ollyProperties.pubsub().type()) {
      case IN_MEMORY -> new InMemoryWsTicketStore(clock);
      case REDIS ->
          new RedisWsTicketStore(
              redisClient.getObject(), ollyProperties.pubsub().redis().keyPrefix(), json);
    };
  }
}
