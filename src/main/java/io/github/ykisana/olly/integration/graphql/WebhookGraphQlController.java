package io.github.ykisana.olly.integration.graphql;

import graphql.GraphQLError;
import graphql.schema.DataFetchingEnvironment;
import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.Page;
import io.github.ykisana.olly.PageRequest;
import io.github.ykisana.olly.integration.CreatedWebhook;
import io.github.ykisana.olly.integration.InvalidWebhookUrlException;
import io.github.ykisana.olly.integration.WebhookDeliverySummary;
import io.github.ykisana.olly.integration.WebhookNotFoundException;
import io.github.ykisana.olly.integration.WebhookService;
import io.github.ykisana.olly.integration.WebhookSummary;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.GraphQlExceptionHandler;
import org.springframework.graphql.data.method.annotation.MutationMapping;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.stereotype.Controller;

@ConditionalOnRole(Role.API)
@Controller
class WebhookGraphQlController {
  private final WebhookService webhooks;

  WebhookGraphQlController(WebhookService webhooks) {
    this.webhooks = webhooks;
  }

  @QueryMapping
  @PreAuthorize("hasRole('OPERATOR')")
  Page<WebhookPayload> webhooks(@Argument String after, @Argument Integer limit) {
    return webhooks.list(PageRequest.of(after, limit)).map(WebhookPayload::from);
  }

  @QueryMapping
  @PreAuthorize("hasRole('OPERATOR')")
  WebhookPayload webhook(@Argument UUID id) {
    return webhooks.find(id).map(WebhookPayload::from).orElse(null);
  }

  @QueryMapping
  @PreAuthorize("hasRole('OPERATOR')")
  Page<WebhookDeliveryPayload> webhookDeliveries(
      @Argument UUID webhookId, @Argument String after, @Argument Integer limit) {
    return webhooks
        .listDeliveries(webhookId, PageRequest.of(after, limit))
        .map(WebhookDeliveryPayload::from);
  }

  @MutationMapping
  @PreAuthorize("hasRole('OPERATOR')")
  CreatedWebhookPayload createWebhook(@Argument CreateWebhookInput input) {
    return CreatedWebhookPayload.from(
        webhooks.create(input.url(), input.description(), input.eventTypes()));
  }

  @MutationMapping
  @PreAuthorize("hasRole('OPERATOR')")
  WebhookPayload updateWebhook(@Argument UUID id, @Argument UpdateWebhookInput input) {
    return WebhookPayload.from(
        webhooks.update(id, input.url(), input.description(), input.eventTypes(), input.enabled()));
  }

  @MutationMapping
  @PreAuthorize("hasRole('OPERATOR')")
  boolean deleteWebhook(@Argument UUID id) {
    webhooks.delete(id);
    return true;
  }

  @GraphQlExceptionHandler(WebhookNotFoundException.class)
  GraphQLError notFound(WebhookNotFoundException e, DataFetchingEnvironment environment) {
    return error(ErrorType.NOT_FOUND, e.getMessage(), environment);
  }

  @GraphQlExceptionHandler({InvalidWebhookUrlException.class, IllegalArgumentException.class})
  GraphQLError badRequest(RuntimeException e, DataFetchingEnvironment environment) {
    return error(ErrorType.BAD_REQUEST, e.getMessage(), environment);
  }

  private static GraphQLError error(
      ErrorType type, String message, DataFetchingEnvironment environment) {
    return GraphQLError.newError()
        .errorType(type)
        .message(message)
        .path(environment.getExecutionStepInfo().getPath())
        .location(environment.getField().getSourceLocation())
        .build();
  }

  private static String iso(Instant instant) {
    return instant == null ? null : instant.toString();
  }

  record CreateWebhookInput(String url, String description, List<String> eventTypes) {}

  record UpdateWebhookInput(
      String url, String description, List<String> eventTypes, Boolean enabled) {}

  record WebhookPayload(
      UUID id,
      String url,
      String description,
      List<String> eventTypes,
      boolean enabled,
      int consecutiveFailures,
      String circuitOpenUntil,
      String createdAt,
      String updatedAt) {
    static WebhookPayload from(WebhookSummary webhook) {
      return new WebhookPayload(
          webhook.id(),
          webhook.url(),
          webhook.description(),
          webhook.eventTypes(),
          webhook.enabled(),
          webhook.consecutiveFailures(),
          iso(webhook.circuitOpenUntil()),
          iso(webhook.createdAt()),
          iso(webhook.updatedAt()));
    }
  }

  record CreatedWebhookPayload(
      UUID id,
      String url,
      String description,
      List<String> eventTypes,
      boolean enabled,
      int consecutiveFailures,
      String circuitOpenUntil,
      String createdAt,
      String updatedAt,
      String signingSecret) {
    static CreatedWebhookPayload from(CreatedWebhook created) {
      WebhookSummary webhook = created.webhook();
      return new CreatedWebhookPayload(
          webhook.id(),
          webhook.url(),
          webhook.description(),
          webhook.eventTypes(),
          webhook.enabled(),
          webhook.consecutiveFailures(),
          iso(webhook.circuitOpenUntil()),
          iso(webhook.createdAt()),
          iso(webhook.updatedAt()),
          created.signingSecret());
    }
  }

  record WebhookDeliveryPayload(
      UUID id,
      UUID webhookId,
      String eventId,
      String eventType,
      String state,
      int attempts,
      String nextAttemptAt,
      Integer lastStatusCode,
      String lastError,
      String deliveredAt,
      String createdAt,
      String updatedAt) {
    static WebhookDeliveryPayload from(WebhookDeliverySummary delivery) {
      return new WebhookDeliveryPayload(
          delivery.id(),
          delivery.webhookId(),
          delivery.eventId(),
          delivery.eventType(),
          delivery.state(),
          delivery.attempts(),
          iso(delivery.nextAttemptAt()),
          delivery.lastStatusCode(),
          delivery.lastError(),
          iso(delivery.deliveredAt()),
          iso(delivery.createdAt()),
          iso(delivery.updatedAt()));
    }
  }
}
