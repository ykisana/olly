package io.github.ykisana.olly.session.graphql;

import graphql.GraphQLError;
import graphql.schema.DataFetchingEnvironment;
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
import io.github.ykisana.olly.session.Session;
import io.github.ykisana.olly.session.SessionNotFoundException;
import io.github.ykisana.olly.session.UnknownInteractionKindException;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.GraphQlExceptionHandler;
import org.springframework.graphql.data.method.annotation.MutationMapping;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.graphql.data.method.annotation.SchemaMapping;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.stereotype.Controller;
import tools.jackson.databind.json.JsonMapper;

@ConditionalOnRole(Role.API)
@Controller
class InteractionGraphQlController {
  private final InteractionService interactions;
  private final InteractionTypes types;
  private final JsonMapper json;

  InteractionGraphQlController(
      InteractionService interactions, InteractionTypes types, JsonMapper json) {
    this.interactions = interactions;
    this.types = types;
    this.json = json;
  }

  @QueryMapping
  Interaction interaction(@Argument UUID id) {
    return interactions.find(id).orElse(null);
  }

  @QueryMapping
  List<InteractionKindInfo> interactionKinds() {
    return types.all().stream()
        .map(type -> new InteractionKindInfo(type.kind().id(), type.displayName()))
        .sorted(Comparator.comparing(InteractionKindInfo::id))
        .toList();
  }

  @SchemaMapping(typeName = "Session")
  Page<Interaction> interactions(Session session, @Argument String after, @Argument Integer limit) {
    return interactions.listForSession(session.getId(), PageRequest.of(after, limit));
  }

  @SchemaMapping(typeName = "Session")
  Interaction latestInteraction(Session session) {
    return interactions.findLatest(session.getId()).orElse(null);
  }

  @SchemaMapping(typeName = "Interaction")
  Object definition(Interaction interaction) {
    return json.readValue(interactions.publicDefinitionJson(interaction), Object.class);
  }

  @MutationMapping
  @PreAuthorize("hasRole('OPERATOR')")
  Interaction createInteraction(@Argument CreateInteractionInput input) {
    return interactions.create(
        input.sessionId(),
        new InteractionKind(input.kind()),
        json.valueToTree(input.definition()),
        input.idempotencyKey());
  }

  @MutationMapping
  @PreAuthorize("hasRole('OPERATOR')")
  Interaction openInteraction(@Argument UUID id) {
    return interactions.open(id);
  }

  @MutationMapping
  @PreAuthorize("hasRole('OPERATOR')")
  Interaction closeInteraction(@Argument UUID id) {
    return interactions.close(id);
  }

  @GraphQlExceptionHandler({SessionNotFoundException.class, InteractionNotFoundException.class})
  GraphQLError notFound(RuntimeException e, DataFetchingEnvironment environment) {
    return error(ErrorType.NOT_FOUND, e.getMessage(), environment);
  }

  @GraphQlExceptionHandler({
    UnknownInteractionKindException.class,
    InvalidInteractionDefinitionException.class,
    InteractionStateException.class,
    IllegalArgumentException.class
  })
  GraphQLError badRequest(RuntimeException e, DataFetchingEnvironment environment) {
    return error(ErrorType.BAD_REQUEST, e.getMessage(), environment);
  }

  @GraphQlExceptionHandler(OptimisticLockingFailureException.class)
  GraphQLError concurrentChange(
      OptimisticLockingFailureException e, DataFetchingEnvironment environment) {
    return error(
        ErrorType.BAD_REQUEST,
        "The interaction was changed by another request; retry.",
        environment);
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

  record CreateInteractionInput(
      UUID sessionId, String kind, Object definition, String idempotencyKey) {}

  record InteractionKindInfo(String id, String displayName) {}
}
