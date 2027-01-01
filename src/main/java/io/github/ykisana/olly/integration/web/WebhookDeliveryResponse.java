package io.github.ykisana.olly.integration.web;

import io.github.ykisana.olly.integration.WebhookDeliverySummary;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

record WebhookDeliveryResponse(
    UUID id,
    UUID webhookId,
    String eventId,
    String eventType,
    String state,
    int attempts,
    Instant nextAttemptAt,
    @Nullable Integer lastStatusCode,
    @Nullable String lastError,
    @Nullable Instant deliveredAt,
    Instant createdAt,
    Instant updatedAt) {
  static WebhookDeliveryResponse from(WebhookDeliverySummary delivery) {
    return new WebhookDeliveryResponse(
        delivery.id(),
        delivery.webhookId(),
        delivery.eventId(),
        delivery.eventType(),
        delivery.state(),
        delivery.attempts(),
        delivery.nextAttemptAt(),
        delivery.lastStatusCode(),
        delivery.lastError(),
        delivery.deliveredAt(),
        delivery.createdAt(),
        delivery.updatedAt());
  }
}
