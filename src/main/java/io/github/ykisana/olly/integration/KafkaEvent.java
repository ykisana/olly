package io.github.ykisana.olly.integration;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.LastModifiedDate;
import org.springframework.data.annotation.Version;
import org.springframework.data.relational.core.mapping.Table;

/**
 * A CloudEvent that Kafka doesn't have yet.
 *
 * @param subject the event's subject, which keeps the events of one session, interaction or room in
 *     one partition
 */
@Table("kafka_events")
record KafkaEvent(
    @Id UUID id,
    UUID tenantId,
    String subject,
    String payload,
    Instant nextAttemptAt,
    @Version Integer version,
    @CreatedDate Instant createdAt,
    @LastModifiedDate Instant updatedAt) {

  static KafkaEvent of(UUID tenantId, CloudEvent event, String payload, Instant now) {
    return new KafkaEvent(
        UUID.fromString(event.id()), tenantId, event.subject(), payload, now, null, null, null);
  }

  /** Keeps other instances from sending this event until then. */
  KafkaEvent leasedUntil(Instant until) {
    return new KafkaEvent(id, tenantId, subject, payload, until, version, createdAt, updatedAt);
  }
}
