package io.github.ykisana.olly.session;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.repository.ListCrudRepository;

interface SessionRepository extends ListCrudRepository<Session, UUID> {
  Optional<Session> findByTenantIdAndId(UUID tenantId, UUID id);

  Optional<Session> findByTenantIdAndIdempotencyKey(UUID tenantId, UUID idempotencyKey);

  /** Finds the open session using this join code; closed sessions have released theirs. */
  Optional<Session> findByTenantIdAndLiveJoinCode(UUID tenantId, String joinCode);
}
