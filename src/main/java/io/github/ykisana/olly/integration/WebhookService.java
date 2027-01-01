package io.github.ykisana.olly.integration;

import io.github.ykisana.olly.Ids;
import io.github.ykisana.olly.Page;
import io.github.ykisana.olly.PageRequest;
import io.github.ykisana.olly.identity.TenantContext;
import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/** Manages tenant-scoped webhook subscriptions with SSRF validation and HMAC signing secrets. */
@Service
public class WebhookService {
  private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {};

  private final WebhookRepository webhooks;
  private final WebhookDeliveryRepository deliveries;
  private final WebhookUrlValidator urlValidator;
  private final TenantContext tenants;
  private final JsonMapper json;
  private final TransactionTemplate transactions;

  WebhookService(
      WebhookRepository webhooks,
      WebhookDeliveryRepository deliveries,
      WebhookUrlValidator urlValidator,
      TenantContext tenants,
      JsonMapper json,
      TransactionTemplate transactions) {
    this.webhooks = webhooks;
    this.deliveries = deliveries;
    this.urlValidator = urlValidator;
    this.tenants = tenants;
    this.json = json;
    this.transactions = transactions;
  }

  /** Creates a webhook in the current tenant and returns its signing secret once. */
  public CreatedWebhook create(String url, String description, List<String> eventTypes) {
    URI validatedUrl = urlValidator.validate(url);
    List<String> normalizedEvents = normalizeEventTypes(eventTypes);
    String secret = WebhookSigner.generateSecret();
    Webhook saved =
        webhooks.save(
            Webhook.create(
                Ids.newId(),
                tenants.currentTenantId(),
                validatedUrl.toString(),
                description,
                secret,
                json.writeValueAsString(normalizedEvents)));
    return new CreatedWebhook(toSummary(saved), secret);
  }

  /** Lists webhooks belonging to the current tenant, oldest first. */
  public Page<WebhookSummary> list(PageRequest request) {
    List<Webhook> found =
        webhooks.findByTenantIdAndIdGreaterThanOrderById(
            tenants.currentTenantId(), request.above(), request.rows());
    return request.page(found, Webhook::getId).map(this::toSummary);
  }

  /** Finds one webhook in the current tenant. */
  public Optional<WebhookSummary> find(UUID id) {
    return webhooks.findByTenantIdAndId(tenants.currentTenantId(), id).map(this::toSummary);
  }

  /** Updates any non-null fields on a webhook in the current tenant. */
  public WebhookSummary update(
      UUID id, String url, String description, List<String> eventTypes, Boolean enabled) {
    String validatedUrl = url == null ? null : urlValidator.validate(url).toString();
    String serializedEvents =
        eventTypes == null ? null : json.writeValueAsString(normalizeEventTypes(eventTypes));
    return transactions.execute(_ -> {
      Webhook webhook = lock(id);
      webhook.update(validatedUrl, description, serializedEvents, enabled);
      return toSummary(webhooks.save(webhook));
    });
  }

  /** Deletes a webhook (and cascades its delivery history) in the current tenant. */
  public void delete(UUID id) {
    transactions.executeWithoutResult(_ -> webhooks.delete(lock(id)));
  }

  /** Locks the webhook, because every delivery to it can change its count of failures. */
  private Webhook lock(UUID id) {
    return webhooks
        .lockByTenantIdAndId(tenants.currentTenantId(), id)
        .orElseThrow(() -> new WebhookNotFoundException(id));
  }

  /** Lists the deliveries of a webhook in the current tenant, newest first. */
  public Page<WebhookDeliverySummary> listDeliveries(UUID webhookId, PageRequest request) {
    UUID tenantId = tenants.currentTenantId();
    webhooks
        .findByTenantIdAndId(tenantId, webhookId)
        .orElseThrow(() -> new WebhookNotFoundException(webhookId));
    List<WebhookDeliverySummary> found =
        deliveries.listNewestFirst(tenantId, webhookId, request.below(), request.rows().max());
    return request.page(found, WebhookDeliverySummary::id);
  }

  List<String> parseEventTypes(Webhook webhook) {
    return json.readValue(webhook.getEventTypes(), STRING_LIST);
  }

  WebhookSummary toSummary(Webhook webhook) {
    return new WebhookSummary(
        webhook.getId(),
        webhook.getUrl(),
        webhook.getDescription(),
        parseEventTypes(webhook),
        webhook.isEnabled(),
        webhook.getConsecutiveFailures(),
        webhook.getCircuitOpenUntil(),
        webhook.getCreatedAt(),
        webhook.getUpdatedAt());
  }

  private static List<String> normalizeEventTypes(List<String> raw) {
    if (raw == null || raw.isEmpty()) {
      throw new IllegalArgumentException("Webhook must subscribe to at least one event type.");
    }
    TreeSet<String> normalized = new TreeSet<>();
    for (String entry : raw) {
      if (entry == null || entry.isBlank()) {
        throw new IllegalArgumentException("Webhook event type must not be blank.");
      }
      String trimmed = entry.strip();
      if (!CloudEventTypes.isSupportedSubscription(trimmed)) {
        throw new IllegalArgumentException("Unsupported webhook event type '" + trimmed + "'.");
      }
      normalized.add(trimmed);
    }
    return List.copyOf(normalized);
  }
}
