package io.github.ykisana.olly.voting.graphql;

import graphql.GraphQLError;
import graphql.schema.DataFetchingEnvironment;
import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.session.SessionNotFoundException;
import io.github.ykisana.olly.voting.leaderboard.LeaderboardEntry;
import io.github.ykisana.olly.voting.leaderboard.LeaderboardService;
import java.util.List;
import java.util.UUID;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.GraphQlExceptionHandler;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.stereotype.Controller;

@ConditionalOnRole(Role.API)
@Controller
class LeaderboardGraphQlController {
  private final LeaderboardService leaderboard;

  LeaderboardGraphQlController(LeaderboardService leaderboard) {
    this.leaderboard = leaderboard;
  }

  @QueryMapping
  List<LeaderboardEntry> leaderboard(@Argument UUID sessionId, @Argument Integer limit) {
    return limit == null ? leaderboard.top(sessionId) : leaderboard.top(sessionId, limit);
  }

  @GraphQlExceptionHandler(SessionNotFoundException.class)
  GraphQLError notFound(SessionNotFoundException e, DataFetchingEnvironment environment) {
    return error(ErrorType.NOT_FOUND, e.getMessage(), environment);
  }

  @GraphQlExceptionHandler(IllegalArgumentException.class)
  GraphQLError badRequest(IllegalArgumentException e, DataFetchingEnvironment environment) {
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
}
