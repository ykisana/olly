package io.github.ykisana.olly.session;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.data.repository.ListCrudRepository;

interface InteractionRepository extends ListCrudRepository<Interaction, UUID> {
  Optional<Interaction> findByTenantIdAndId(UUID tenantId, UUID id);

  Optional<Interaction> findByTenantIdAndSessionIdAndIdempotencyKey(
      UUID tenantId, UUID sessionId, UUID idempotencyKey);

  List<Interaction> findByTenantIdAndSessionIdAndIdGreaterThanOrderById(
      UUID tenantId, UUID sessionId, UUID above, Limit limit);

  Optional<Interaction> findFirstByTenantIdAndSessionIdAndOpenedAtNotNullOrderByOpenedAtDescIdDesc(
      UUID tenantId, UUID sessionId);
}
