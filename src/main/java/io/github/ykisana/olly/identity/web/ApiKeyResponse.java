package io.github.ykisana.olly.identity.web;

import io.github.ykisana.olly.identity.ApiKeySummary;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

record ApiKeyResponse(
    UUID id, String name, String keyPrefix, Instant createdAt, @Nullable Instant revokedAt) {
  static ApiKeyResponse from(ApiKeySummary key) {
    return new ApiKeyResponse(
        key.id(), key.name(), key.keyPrefix(), key.createdAt(), key.revokedAt());
  }
}
