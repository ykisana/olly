package io.github.ykisana.olly.session.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.session.InvalidKindException;
import io.github.ykisana.olly.session.Session;
import io.github.ykisana.olly.session.SessionKind;
import io.github.ykisana.olly.session.SessionNotFoundException;
import io.github.ykisana.olly.session.SessionService;
import io.github.ykisana.olly.session.SessionTypes;
import io.github.ykisana.olly.session.UnknownSessionKindException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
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
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

@ConditionalOnRole(Role.API)
@Tag(name = "Sessions")
@RestController
@RequestMapping("/api/{version}")
class SessionController {
  private final SessionService sessions;
  private final SessionTypes types;

  SessionController(SessionService sessions, SessionTypes types) {
    this.sessions = sessions;
    this.types = types;
  }

  @Operation(
      description =
          "Send an Idempotency-Key, a new UUID for each session, to repeat the request safely if its"
              + " answer gets lost.")
  @PostMapping(path = "/sessions", version = "v1")
  @ResponseStatus(HttpStatus.CREATED)
  ResponseEntity<SessionResponse> createSession(
      @Parameter(schema = @Schema(format = "uuid"))
          @RequestHeader(name = "Idempotency-Key", required = false)
          String idempotencyKey,
      @Valid @RequestBody CreateSessionRequest request,
      UriComponentsBuilder uri) {
    Session session = sessions.create(new SessionKind(request.kind()), idempotencyKey);
    URI location = uri.path("/api/v1/sessions/{id}").buildAndExpand(session.getId()).toUri();
    return ResponseEntity.created(location).body(SessionResponse.from(session));
  }

  @GetMapping(path = "/sessions/{id}", version = "v1")
  SessionResponse getSession(@PathVariable UUID id) {
    return sessions
        .find(id)
        .map(SessionResponse::from)
        .orElseThrow(() -> new SessionNotFoundException(id));
  }

  @GetMapping(path = "/session-kinds", version = "v1")
  List<SessionKindResponse> listSessionKinds() {
    return types.all().stream()
        .map(SessionKindResponse::from)
        .sorted(Comparator.comparing(SessionKindResponse::id))
        .toList();
  }

  @ExceptionHandler(SessionNotFoundException.class)
  ProblemDetail notFound(SessionNotFoundException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    problem.setTitle("Session not found");
    return problem;
  }

  @ExceptionHandler({UnknownSessionKindException.class, InvalidKindException.class})
  ProblemDetail badKind(RuntimeException e) {
    ProblemDetail problem =
        ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    problem.setTitle("Invalid session kind");
    return problem;
  }
}
