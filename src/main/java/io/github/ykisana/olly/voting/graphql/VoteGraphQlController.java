package io.github.ykisana.olly.voting.graphql;

import graphql.GraphQLError;
import graphql.schema.DataFetchingEnvironment;
import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.voting.ingest.InteractionNotOpenException;
import io.github.ykisana.olly.voting.ingest.InvalidVoteException;
import io.github.ykisana.olly.voting.ingest.ParticipantMismatchException;
import io.github.ykisana.olly.voting.ingest.VoteNotConfirmedException;
import io.github.ykisana.olly.voting.ingest.VoteService;
import java.util.UUID;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.GraphQlExceptionHandler;
import org.springframework.graphql.data.method.annotation.MutationMapping;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.stereotype.Controller;

@ConditionalOnRole(Role.API)
@Controller
class VoteGraphQlController {
  private final VoteService votes;

  VoteGraphQlController(VoteService votes) {
    this.votes = votes;
  }

  @MutationMapping
  CastVotePayload castVote(@Argument CastVoteInput input) {
    votes.cast(input.interactionId(), input.voteId(), input.participantId(), input.choice());
    return new CastVotePayload(input.voteId());
  }

  @GraphQlExceptionHandler({InteractionNotOpenException.class, InvalidVoteException.class})
  GraphQLError badRequest(RuntimeException e, DataFetchingEnvironment environment) {
    return error(ErrorType.BAD_REQUEST, e.getMessage(), environment);
  }

  @GraphQlExceptionHandler(ParticipantMismatchException.class)
  GraphQLError forbidden(ParticipantMismatchException e, DataFetchingEnvironment environment) {
    return error(ErrorType.FORBIDDEN, e.getMessage(), environment);
  }

  @GraphQlExceptionHandler(VoteNotConfirmedException.class)
  GraphQLError notConfirmed(VoteNotConfirmedException e, DataFetchingEnvironment environment) {
    return error(ErrorType.INTERNAL_ERROR, e.getMessage(), environment);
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

  record CastVoteInput(UUID interactionId, UUID voteId, UUID participantId, String choice) {}

  record CastVotePayload(UUID voteId) {}
}
