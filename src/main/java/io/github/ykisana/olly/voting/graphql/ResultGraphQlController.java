package io.github.ykisana.olly.voting.graphql;

import graphql.GraphQLError;
import graphql.schema.DataFetchingEnvironment;
import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.voting.result.InteractionResult;
import io.github.ykisana.olly.voting.result.ResultService;
import io.github.ykisana.olly.voting.result.ResultUnavailableException;
import java.util.UUID;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.GraphQlExceptionHandler;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.stereotype.Controller;

@ConditionalOnRole(Role.API)
@Controller
class ResultGraphQlController {
  private final ResultService results;

  ResultGraphQlController(ResultService results) {
    this.results = results;
  }

  @QueryMapping
  InteractionResult result(@Argument UUID interactionId) {
    return results.find(interactionId).orElse(null);
  }

  @GraphQlExceptionHandler(ResultUnavailableException.class)
  GraphQLError unavailable(ResultUnavailableException e, DataFetchingEnvironment environment) {
    return GraphQLError.newError()
        .errorType(ErrorType.NOT_FOUND)
        .message(e.getMessage())
        .path(environment.getExecutionStepInfo().getPath())
        .location(environment.getField().getSourceLocation())
        .build();
  }
}
