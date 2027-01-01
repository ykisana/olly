package io.github.ykisana.olly.identity.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal;
import io.github.ykisana.olly.identity.AuthenticationMethodDisabledException;
import io.github.ykisana.olly.identity.CurrentPrincipal;
import io.github.ykisana.olly.identity.ParticipantTokenService;
import io.github.ykisana.olly.identity.WsTicketService;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@ConditionalOnRole(Role.API)
@Tag(name = "Authentication")
@RestController
@RequestMapping("/api/{version}/auth")
class AuthController {
  private final ParticipantTokenService participantTokens;
  private final WsTicketService wsTickets;
  private final CurrentPrincipal principals;

  AuthController(
      ParticipantTokenService participantTokens,
      WsTicketService wsTickets,
      CurrentPrincipal principals) {
    this.participantTokens = participantTokens;
    this.wsTickets = wsTickets;
    this.principals = principals;
  }

  @PostMapping(path = "/participant-token", version = "v1")
  ParticipantTokenResponse issueParticipantToken(
      @RequestBody(required = false) ParticipantTokenRequest request) {
    return ParticipantTokenResponse.from(
        participantTokens.issue(request == null ? null : request.participantId()));
  }

  @PostMapping(path = "/ws-ticket", version = "v1")
  WsTicketResponse issueWsTicket(@Valid @RequestBody WsTicketRequest request) {
    return WsTicketResponse.from(wsTickets.issue(request.roomId(), request.roomToken()));
  }

  @GetMapping(path = "/me", version = "v1")
  PrincipalResponse getPrincipal() {
    AuthenticatedPrincipal principal =
        principals
            .current()
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.UNAUTHORIZED));
    return PrincipalResponse.from(principal);
  }

  @ExceptionHandler(AuthenticationMethodDisabledException.class)
  ProblemDetail disabled(AuthenticationMethodDisabledException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.FORBIDDEN, e.getMessage());
    problem.setTitle("Authentication method disabled");
    return problem;
  }
}
