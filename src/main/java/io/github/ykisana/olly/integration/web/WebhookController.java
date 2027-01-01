package io.github.ykisana.olly.integration.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.Page;
import io.github.ykisana.olly.PageRequest;
import io.github.ykisana.olly.integration.CreatedWebhook;
import io.github.ykisana.olly.integration.InvalidWebhookUrlException;
import io.github.ykisana.olly.integration.WebhookNotFoundException;
import io.github.ykisana.olly.integration.WebhookService;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

@ConditionalOnRole(Role.API)
@Tag(name = "Webhooks")
@RestController
@RequestMapping("/api/{version}")
class WebhookController {
  private final WebhookService webhooks;

  WebhookController(WebhookService webhooks) {
    this.webhooks = webhooks;
  }

  @PostMapping(path = "/webhooks", version = "v1")
  @ResponseStatus(HttpStatus.CREATED)
  ResponseEntity<CreatedWebhookResponse> createWebhook(
      @Valid @RequestBody CreateWebhookRequest request, UriComponentsBuilder uri) {
    CreatedWebhook created =
        webhooks.create(request.url(), request.description(), request.eventTypes());
    URI location = uri.path("/api/v1/webhooks/{id}").buildAndExpand(created.webhook().id()).toUri();
    return ResponseEntity.created(location).body(CreatedWebhookResponse.from(created));
  }

  @GetMapping(path = "/webhooks", version = "v1")
  Page<WebhookResponse> listWebhooks(
      @RequestParam(required = false) String after, @RequestParam(required = false) Integer limit) {
    return webhooks.list(PageRequest.of(after, limit)).map(WebhookResponse::from);
  }

  @GetMapping(path = "/webhooks/{id}", version = "v1")
  WebhookResponse getWebhook(@PathVariable UUID id) {
    return webhooks
        .find(id)
        .map(WebhookResponse::from)
        .orElseThrow(() -> new WebhookNotFoundException(id));
  }

  @PatchMapping(path = "/webhooks/{id}", version = "v1")
  WebhookResponse updateWebhook(@PathVariable UUID id, @RequestBody UpdateWebhookRequest request) {
    return WebhookResponse.from(
        webhooks.update(
            id, request.url(), request.description(), request.eventTypes(), request.enabled()));
  }

  @DeleteMapping(path = "/webhooks/{id}", version = "v1")
  @ResponseStatus(HttpStatus.NO_CONTENT)
  void deleteWebhook(@PathVariable UUID id) {
    webhooks.delete(id);
  }

  @GetMapping(path = "/webhooks/{id}/deliveries", version = "v1")
  Page<WebhookDeliveryResponse> listWebhookDeliveries(
      @PathVariable UUID id,
      @RequestParam(required = false) String after,
      @RequestParam(required = false) Integer limit) {
    return webhooks
        .listDeliveries(id, PageRequest.of(after, limit))
        .map(WebhookDeliveryResponse::from);
  }

  @ExceptionHandler(WebhookNotFoundException.class)
  ProblemDetail notFound(WebhookNotFoundException e) {
    return problem(HttpStatus.NOT_FOUND, "Webhook not found", e);
  }

  @ExceptionHandler({InvalidWebhookUrlException.class, IllegalArgumentException.class})
  ProblemDetail badRequest(RuntimeException e) {
    return problem(HttpStatus.BAD_REQUEST, "Invalid webhook request", e);
  }

  private static ProblemDetail problem(HttpStatus status, String title, RuntimeException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, e.getMessage());
    problem.setTitle(title);
    return problem;
  }
}
