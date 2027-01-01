package io.github.ykisana.olly.integration;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;

interface WebhookRepository extends CrudRepository<Webhook, UUID> {
  List<Webhook> findByTenantIdAndIdGreaterThanOrderById(UUID tenantId, UUID above, Limit limit);

  /** Locks the tenant's enabled webhooks, so none is deleted before its deliveries are saved. */
  @Query(
      """
      SELECT * FROM webhooks WHERE tenant_id = :tenantId AND enabled = TRUE
      ORDER BY created_at, id
      FOR UPDATE
      """)
  List<Webhook> lockEnabled(UUID tenantId);

  @Query("SELECT * FROM webhooks WHERE id = :id FOR UPDATE")
  Optional<Webhook> lockById(UUID id);

  @Query("SELECT * FROM webhooks WHERE tenant_id = :tenantId AND id = :id FOR UPDATE")
  Optional<Webhook> lockByTenantIdAndId(UUID tenantId, UUID id);

  Optional<Webhook> findByTenantIdAndId(UUID tenantId, UUID id);
}
