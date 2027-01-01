package io.github.ykisana.olly.integration;

import io.github.ykisana.olly.Ids;
import io.github.ykisana.olly.room.RoomRoundRevealed;
import io.github.ykisana.olly.session.InteractionClosed;
import io.github.ykisana.olly.session.InteractionOpened;
import io.github.ykisana.olly.session.SessionClosed;
import io.github.ykisana.olly.session.SessionCreated;
import io.github.ykisana.olly.voting.InteractionResultFinalized;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Queues a {@code PENDING} delivery of each domain event for every enabled webhook of its tenant
 * that subscribes to it. The rows are saved in the event's own transaction, so an event has them
 * exactly when it happened, even if the instance stops right after.
 */
@Component
class WebhookEventListener {
  private final CloudEventMapper mapper;
  private final WebhookRepository webhooks;
  private final WebhookDeliveryRepository deliveries;
  private final WebhookService webhookService;
  private final JsonMapper json;
  private final Clock clock;

  WebhookEventListener(
      CloudEventMapper mapper,
      WebhookRepository webhooks,
      WebhookDeliveryRepository deliveries,
      WebhookService webhookService,
      JsonMapper json,
      Clock clock) {
    this.mapper = mapper;
    this.webhooks = webhooks;
    this.deliveries = deliveries;
    this.webhookService = webhookService;
    this.json = json;
    this.clock = clock;
  }

  @EventListener
  void on(SessionCreated event) {
    enqueue(mapper.from(event));
  }

  @EventListener
  void on(SessionClosed event) {
    enqueue(mapper.from(event));
  }

  @EventListener
  void on(InteractionOpened event) {
    enqueue(mapper.from(event));
  }

  @EventListener
  void on(InteractionClosed event) {
    enqueue(mapper.from(event));
  }

  @EventListener
  void on(InteractionResultFinalized event) {
    enqueue(mapper.from(event));
  }

  @EventListener
  void on(RoomRoundRevealed event) {
    enqueue(mapper.from(event));
  }

  private void enqueue(MappedCloudEvent mapped) {
    List<Webhook> enabled = webhooks.lockEnabled(mapped.tenantId());
    if (enabled.isEmpty()) {
      return;
    }
    CloudEvent cloudEvent = mapped.event();
    String payload = null;
    Instant now = clock.instant();
    for (Webhook webhook : enabled) {
      List<String> subscribed = webhookService.parseEventTypes(webhook);
      if (!subscribed.contains(CloudEventTypes.WILDCARD)
          && !subscribed.contains(cloudEvent.type())) {
        continue;
      }
      if (payload == null) {
        payload = json.writeValueAsString(cloudEvent);
      }
      deliveries.save(
          WebhookDelivery.pending(
              Ids.newId(),
              mapped.tenantId(),
              webhook.getId(),
              cloudEvent.id(),
              cloudEvent.type(),
              payload,
              now));
    }
  }
}
