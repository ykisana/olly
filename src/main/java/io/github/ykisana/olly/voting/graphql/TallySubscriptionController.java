package io.github.ykisana.olly.voting.graphql;

import graphql.GraphQLError;
import graphql.schema.DataFetchingEnvironment;
import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.session.InteractionNotFoundException;
import io.github.ykisana.olly.voting.tally.TallyService;
import io.github.ykisana.olly.voting.tally.TallySnapshot;
import java.util.UUID;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.GraphQlExceptionHandler;
import org.springframework.graphql.data.method.annotation.SubscriptionMapping;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.stereotype.Controller;
import reactor.core.publisher.Flux;

@ConditionalOnRole(Role.GATEWAY)
@Controller
class TallySubscriptionController {
  private final TallyService tallies;

  TallySubscriptionController(TallyService tallies) {
    this.tallies = tallies;
  }

  @SubscriptionMapping
  Flux<TallySnapshot> tallyUpdated(@Argument UUID interactionId) {
    return tallies.updates(interactionId);
  }

  @GraphQlExceptionHandler(InteractionNotFoundException.class)
  GraphQLError notFound(InteractionNotFoundException e, DataFetchingEnvironment environment) {
    return GraphQLError.newError()
        .errorType(ErrorType.NOT_FOUND)
        .message(e.getMessage())
        .path(environment.getExecutionStepInfo().getPath())
        .location(environment.getField().getSourceLocation())
        .build();
  }
}
