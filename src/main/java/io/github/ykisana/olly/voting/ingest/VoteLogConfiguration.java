package io.github.ykisana.olly.voting.ingest;

import io.github.ykisana.olly.KafkaTopics;
import io.github.ykisana.olly.OllyProperties;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
class VoteLogConfiguration {
  @Bean
  @ConditionalOnProperty(
      name = "olly.event-log.type",
      havingValue = "in-memory",
      matchIfMissing = true)
  InMemoryVoteLog inMemoryVoteLog() {
    return new InMemoryVoteLog();
  }

  @Bean
  @ConditionalOnProperty(name = "olly.event-log.type", havingValue = "kafka")
  KafkaVoteLog kafkaVoteLog(
      OllyProperties olly, KafkaTopics topics, JsonMapper json, ObservationRegistry observations) {
    return new KafkaVoteLog(olly.eventLog().kafka(), topics, json, observations);
  }
}
