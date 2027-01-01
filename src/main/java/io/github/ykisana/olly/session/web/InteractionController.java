package io.github.ykisana.olly.session.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.Page;
import io.github.ykisana.olly.PageRequest;
import io.github.ykisana.olly.session.Interaction;
import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.session.InteractionNotFoundException;
import io.github.ykisana.olly.session.InteractionService;
import io.github.ykisana.olly.session.InteractionStateException;
import io.github.ykisana.olly.session.InteractionTypes;
import io.github.ykisana.olly.session.InvalidInteractionDefinitionException;
import io.github.ykisana.olly.session.InvalidKindException;
import io.github.ykisana.olly.session.SessionNotFoundException;
import io.github.ykisana.olly.session.UnknownInteractionKindException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

@ConditionalOnRole(Role.API)
@Tag(name = "Interactions")
@RestController
@RequestMapping("/api/{version}")
class InteractionController {
  private final InteractionService interactions;
  private final InteractionTypes types;

  InteractionController(InteractionService interactions, InteractionTypes types) {
    this.interactions = interactions;
    this.types = types;
  }

  @Operation(
      description =
          "Send an Idempotency-Key, a new UUID for each interaction, to repeat the request safely if its"
              + " answer gets lost.")
  @PostMapping(path = "/sessions/{sessionId}/interactions", version = "v1")
  @ResponseStatus(HttpStatus.CREATED)
  ResponseEntity<InteractionResponse> createInteraction(
      @PathVariable UUID sessionId,
      @Parameter(schema = @Schema(format = "uuid"))
          @RequestHeader(name = "Idempotency-Key", required = false)
          String idempotencyKey,
      @Valid @RequestBody CreateInteractionRequest request,
      UriComponentsBuilder uri) {
    Interaction interaction =
        interactions.create(
            sessionId, new InteractionKind(request.kind()), request.definition(), idempotencyKey);
    URI location =
        uri.path("/api/v1/interactions/{id}").buildAndExpand(interaction.getId()).toUri();
    return ResponseEntity.created(location).body(toResponse(interaction));
  }

  @GetMapping(path = "/sessions/{sessionId}/interactions", version = "v1")
  Page<InteractionResponse> listInteractions(
      @PathVariable UUID sessionId,
      @RequestParam(required = false) String after,
      @RequestParam(required = false) Integer limit) {
    return interactions
        .listForSession(sessionId, PageRequest.of(after, limit))
        .map(this::toResponse);
  }

  @Operation(summary = "The interaction that was opened last, open or closed")
  @GetMapping(path = "/sessions/{sessionId}/interactions/latest", version = "v1")
  InteractionResponse getLatestInteraction(@PathVariable UUID sessionId) {
    return interactions
        .findLatest(sessionId)
        .map(this::toResponse)
        .orElseThrow(() -> InteractionNotFoundException.noneOpened(sessionId));
  }

  @GetMapping(path = "/interactions/{id}", version = "v1")
  InteractionResponse getInteraction(@PathVariable UUID id) {
    return interactions
        .find(id)
        .map(this::toResponse)
        .orElseThrow(() -> new InteractionNotFoundException(id));
  }

  @PostMapping(path = "/interactions/{id}/open", version = "v1")
  InteractionResponse openInteraction(@PathVariable UUID id) {
    return toResponse(interactions.open(id));
  }

  @PostMapping(path = "/interactions/{id}/close", version = "v1")
  InteractionResponse closeInteraction(@PathVariable UUID id) {
    return toResponse(interactions.close(id));
  }

  private InteractionResponse toResponse(Interaction interaction) {
    return InteractionResponse.from(interaction, interactions.publicDefinitionJson(interaction));
  }

  @GetMapping(path = "/interaction-kinds", version = "v1")
  List<InteractionKindResponse> listInteractionKinds() {
    return types.all().stream()
        .map(InteractionKindResponse::from)
        .sorted(Comparator.comparing(InteractionKindResponse::id))
        .toList();
  }

  @ExceptionHandler(SessionNotFoundException.class)
  ProblemDetail sessionNotFound(SessionNotFoundException e) {
    return problem(HttpStatus.NOT_FOUND, "Session not found", e);
  }

  @ExceptionHandler(InteractionNotFoundException.class)
  ProblemDetail notFound(InteractionNotFoundException e) {
    return problem(HttpStatus.NOT_FOUND, "Interaction not found", e);
  }

  @ExceptionHandler({UnknownInteractionKindException.class, InvalidKindException.class})
  ProblemDetail badKind(RuntimeException e) {
    return problem(HttpStatus.BAD_REQUEST, "Invalid interaction kind", e);
  }

  @ExceptionHandler(InvalidInteractionDefinitionException.class)
  ProblemDetail badDefinition(InvalidInteractionDefinitionException e) {
    return problem(HttpStatus.BAD_REQUEST, "Invalid interaction definition", e);
  }

  @ExceptionHandler(InteractionStateException.class)
  ProblemDetail conflict(InteractionStateException e) {
    return problem(HttpStatus.CONFLICT, "Interaction state conflict", e);
  }

  @ExceptionHandler(OptimisticLockingFailureException.class)
  ProblemDetail concurrentChange(OptimisticLockingFailureException e) {
    ProblemDetail problem =
        ProblemDetail.forStatusAndDetail(
            HttpStatus.CONFLICT, "The interaction was changed by another request; retry.");
    problem.setTitle("Concurrent change");
    return problem;
  }

  private static ProblemDetail problem(HttpStatus status, String title, RuntimeException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, e.getMessage());
    problem.setTitle(title);
    return problem;
  }
}
