package io.github.ykisana.olly.identity.web;

import io.github.ykisana.olly.identity.CreatedApiKey;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

record CreatedApiKeyResponse(
    UUID id,
    String name,
    String keyPrefix,
    Instant createdAt,
    @Nullable Instant revokedAt,
    String secretKey) {
  static CreatedApiKeyResponse from(CreatedApiKey created) {
    var key = created.key();
    return new CreatedApiKeyResponse(
        key.id(),
        key.name(),
        key.keyPrefix(),
        key.createdAt(),
        key.revokedAt(),
        created.secretKey());
  }
}
