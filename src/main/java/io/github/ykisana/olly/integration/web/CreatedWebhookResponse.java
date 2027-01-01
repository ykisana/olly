package io.github.ykisana.olly.integration.web;

import io.github.ykisana.olly.integration.CreatedWebhook;
import io.github.ykisana.olly.integration.WebhookSummary;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

record CreatedWebhookResponse(
    UUID id,
    String url,
    @Nullable String description,
    List<String> eventTypes,
    boolean enabled,
    int consecutiveFailures,
    @Nullable Instant circuitOpenUntil,
    Instant createdAt,
    Instant updatedAt,
    String signingSecret) {
  static CreatedWebhookResponse from(CreatedWebhook created) {
    WebhookSummary webhook = created.webhook();
    return new CreatedWebhookResponse(
        webhook.id(),
        webhook.url(),
        webhook.description(),
        webhook.eventTypes(),
        webhook.enabled(),
        webhook.consecutiveFailures(),
        webhook.circuitOpenUntil(),
        webhook.createdAt(),
        webhook.updatedAt(),
        created.signingSecret());
  }
}
