package io.github.ykisana.olly.room.routing;

import io.github.ykisana.olly.KafkaTopics;
import io.github.ykisana.olly.OllyProperties;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class RoomRouterConfiguration {
  @Bean
  RoomRouter roomRouter(
      OllyProperties properties,
      ObjectProvider<KafkaTopics> kafkaTopics,
      ObservationRegistry observations) {
    return switch (properties.eventLog().type()) {
      case IN_MEMORY -> new LocalRoomRouter();
      case KAFKA ->
          new KafkaRoomRouter(properties.eventLog().kafka(), kafkaTopics.getObject(), observations);
    };
  }
}
