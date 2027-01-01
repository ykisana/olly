package io.github.ykisana.olly.integration;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;

interface WebhookDeliveryRepository extends CrudRepository<WebhookDelivery, UUID> {
  /** Locks the rows until the transaction ends, passing over rows other instances have locked. */
  @Query(
      """
      SELECT * FROM webhook_deliveries
      WHERE state = 'PENDING' AND next_attempt_at <= :now AND webhook_id NOT IN (:busyWebhooks)
      ORDER BY next_attempt_at, id
      LIMIT :limit
      FOR UPDATE SKIP LOCKED
      """)
  List<WebhookDelivery> lockDue(Instant now, Collection<UUID> busyWebhooks, int limit);

  /** Locks rows like {@link #lockDue}. A delivery's next attempt is when it finished, if it has. */
  @Query(
      """
      SELECT id FROM webhook_deliveries
      WHERE state IN ('DELIVERED', 'FAILED') AND next_attempt_at < :finishedBefore
      LIMIT :limit
      FOR UPDATE SKIP LOCKED
      """)
  List<UUID> lockFinished(Instant finishedBefore, int limit);

  /** Leaves the payloads in the database, because they can be large. */
  @Query(
      """
      SELECT id, webhook_id, event_id, event_type, state, attempts, next_attempt_at,
             last_status_code, last_error, delivered_at, created_at, updated_at
      FROM webhook_deliveries
      WHERE tenant_id = :tenantId AND webhook_id = :webhookId AND id < :below
      ORDER BY id DESC
      LIMIT :limit
      """)
  List<WebhookDeliverySummary> listNewestFirst(
      UUID tenantId, UUID webhookId, UUID below, int limit);
}
