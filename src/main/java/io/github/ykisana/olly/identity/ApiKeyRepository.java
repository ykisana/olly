package io.github.ykisana.olly.identity;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.data.repository.ListCrudRepository;

interface ApiKeyRepository extends ListCrudRepository<ApiKey, UUID> {
  Optional<ApiKey> findByTenantIdAndId(UUID tenantId, UUID id);

  List<ApiKey> findByTenantIdAndIdGreaterThanOrderById(UUID tenantId, UUID above, Limit limit);

  Optional<ApiKey> findByKeyHash(String keyHash);
}
