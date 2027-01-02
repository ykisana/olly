package io.github.ykisana.olly.integration;

import io.github.ykisana.olly.Ids;
import io.github.ykisana.olly.OllyProperties;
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
 * Turns each domain event into one CloudEvent for the outside. Queues a {@code PENDING} delivery of
 * it for every enabled webhook of its tenant that subscribes to it, and the event itself for Kafka
 * if that's configured. The rows are saved in the event's own transaction, so an event has them
 * exactly when it happened, even if the instance stops right after.
 */
@Component
class CloudEventListener {
  private final CloudEventMapper mapper;
  private final WebhookRepository webhooks;
  private final WebhookDeliveryRepository deliveries;
  private final WebhookService webhookService;
  private final JsonMapper json;
  private final Clock clock;
  private final KafkaEventRepository kafkaEvents;
  private final boolean toKafka;

  CloudEventListener(
      CloudEventMapper mapper,
      WebhookRepository webhooks,
      WebhookDeliveryRepository deliveries,
      WebhookService webhookService,
      JsonMapper json,
      Clock clock,
      KafkaEventRepository kafkaEvents,
      OllyProperties olly) {
    this.mapper = mapper;
    this.webhooks = webhooks;
    this.deliveries = deliveries;
    this.webhookService = webhookService;
    this.json = json;
    this.clock = clock;
    this.kafkaEvents = kafkaEvents;
    this.toKafka = olly.integration().kafkaTopic() != null;
  }

  @EventListener
  void on(SessionCreated event) {
    publish(mapper.from(event));
  }

  @EventListener
  void on(SessionClosed event) {
    publish(mapper.from(event));
  }

  @EventListener
  void on(InteractionOpened event) {
    publish(mapper.from(event));
  }

  @EventListener
  void on(InteractionClosed event) {
    publish(mapper.from(event));
  }

  @EventListener
  void on(InteractionResultFinalized event) {
    publish(mapper.from(event));
  }

  @EventListener
  void on(RoomRoundRevealed event) {
    publish(mapper.from(event));
  }

  private void publish(MappedCloudEvent mapped) {
    List<Webhook> enabled = webhooks.lockEnabled(mapped.tenantId());
    if (enabled.isEmpty() && !toKafka) {
      return;
    }
    CloudEvent cloudEvent = mapped.event();
    String payload = json.writeValueAsString(cloudEvent);
    Instant now = clock.instant();
    if (toKafka) {
      kafkaEvents.save(KafkaEvent.of(mapped.tenantId(), cloudEvent, payload, now));
    }
    for (Webhook webhook : enabled) {
      List<String> subscribed = webhookService.parseEventTypes(webhook);
      if (!subscribed.contains(CloudEventTypes.WILDCARD)
          && !subscribed.contains(cloudEvent.type())) {
        continue;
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
