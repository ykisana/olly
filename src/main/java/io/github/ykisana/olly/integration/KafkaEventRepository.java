package io.github.ykisana.olly.integration;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;

interface KafkaEventRepository extends CrudRepository<KafkaEvent, UUID> {
  /** Locks the rows until the transaction ends, passing over rows other instances have locked. */
  @Query(
      """
      SELECT * FROM kafka_events
      WHERE next_attempt_at <= :now
      ORDER BY next_attempt_at, id
      LIMIT :limit
      FOR UPDATE SKIP LOCKED
      """)
  List<KafkaEvent> lockDue(Instant now, int limit);
}
