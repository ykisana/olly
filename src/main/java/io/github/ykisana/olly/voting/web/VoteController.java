package io.github.ykisana.olly.voting.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.voting.ingest.InteractionNotOpenException;
import io.github.ykisana.olly.voting.ingest.InvalidVoteException;
import io.github.ykisana.olly.voting.ingest.ParticipantMismatchException;
import io.github.ykisana.olly.voting.ingest.VoteNotConfirmedException;
import io.github.ykisana.olly.voting.ingest.VoteService;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@ConditionalOnRole(Role.API)
@Tag(name = "Voting")
@RestController
@RequestMapping("/api/{version}")
class VoteController {
  private final VoteService votes;

  VoteController(VoteService votes) {
    this.votes = votes;
  }

  @PostMapping(path = "/interactions/{interactionId}/votes", version = "v1")
  @ResponseStatus(HttpStatus.ACCEPTED)
  VoteResponse castVote(
      @PathVariable UUID interactionId, @Valid @RequestBody CastVoteRequest request) {
    votes.cast(interactionId, request.voteId(), request.participantId(), request.choice());
    return new VoteResponse(request.voteId());
  }

  @ExceptionHandler(InteractionNotOpenException.class)
  ProblemDetail notOpen(InteractionNotOpenException e) {
    return problem(HttpStatus.CONFLICT, "Interaction not open", e);
  }

  @ExceptionHandler(InvalidVoteException.class)
  ProblemDetail invalid(InvalidVoteException e) {
    return problem(HttpStatus.BAD_REQUEST, "Invalid vote", e);
  }

  @ExceptionHandler(ParticipantMismatchException.class)
  ProblemDetail mismatch(ParticipantMismatchException e) {
    return problem(HttpStatus.FORBIDDEN, "Participant mismatch", e);
  }

  @ExceptionHandler(VoteNotConfirmedException.class)
  ProblemDetail notConfirmed(VoteNotConfirmedException e) {
    return problem(HttpStatus.SERVICE_UNAVAILABLE, "Vote not confirmed", e);
  }

  private static ProblemDetail problem(HttpStatus status, String title, RuntimeException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, e.getMessage());
    problem.setTitle(title);
    return problem;
  }
}
