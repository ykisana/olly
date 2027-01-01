package io.github.ykisana.olly.identity.graphql;

import graphql.GraphQLError;
import graphql.schema.DataFetchingEnvironment;
import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.Page;
import io.github.ykisana.olly.PageRequest;
import io.github.ykisana.olly.identity.ApiKeyNotFoundException;
import io.github.ykisana.olly.identity.ApiKeyService;
import io.github.ykisana.olly.identity.ApiKeyStateException;
import io.github.ykisana.olly.identity.ApiKeySummary;
import io.github.ykisana.olly.identity.CreatedApiKey;
import java.time.Instant;
import java.util.UUID;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.GraphQlExceptionHandler;
import org.springframework.graphql.data.method.annotation.MutationMapping;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.stereotype.Controller;

@ConditionalOnRole(Role.API)
@Controller
class ApiKeyGraphQlController {
  private final ApiKeyService apiKeys;

  ApiKeyGraphQlController(ApiKeyService apiKeys) {
    this.apiKeys = apiKeys;
  }

  @QueryMapping
  @PreAuthorize("hasRole('OPERATOR')")
  Page<ApiKeyPayload> apiKeys(@Argument String after, @Argument Integer limit) {
    return apiKeys.list(PageRequest.of(after, limit)).map(ApiKeyPayload::from);
  }

  @QueryMapping
  @PreAuthorize("hasRole('OPERATOR')")
  ApiKeyPayload apiKey(@Argument UUID id) {
    return apiKeys.find(id).map(ApiKeyPayload::from).orElse(null);
  }

  @MutationMapping
  @PreAuthorize("hasRole('OPERATOR')")
  CreatedApiKeyPayload createApiKey(@Argument CreateApiKeyInput input) {
    return CreatedApiKeyPayload.from(apiKeys.create(input.name()));
  }

  @MutationMapping
  @PreAuthorize("hasRole('OPERATOR')")
  ApiKeyPayload revokeApiKey(@Argument UUID id) {
    return ApiKeyPayload.from(apiKeys.revoke(id));
  }

  @GraphQlExceptionHandler(ApiKeyNotFoundException.class)
  GraphQLError notFound(ApiKeyNotFoundException e, DataFetchingEnvironment environment) {
    return error(ErrorType.NOT_FOUND, e.getMessage(), environment);
  }

  @GraphQlExceptionHandler({ApiKeyStateException.class, IllegalArgumentException.class})
  GraphQLError badRequest(RuntimeException e, DataFetchingEnvironment environment) {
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

  private static String iso(Instant instant) {
    return instant == null ? null : instant.toString();
  }

  record CreateApiKeyInput(String name) {}

  record ApiKeyPayload(UUID id, String name, String keyPrefix, String createdAt, String revokedAt) {
    static ApiKeyPayload from(ApiKeySummary key) {
      return new ApiKeyPayload(
          key.id(), key.name(), key.keyPrefix(), iso(key.createdAt()), iso(key.revokedAt()));
    }
  }

  record CreatedApiKeyPayload(
      UUID id,
      String name,
      String keyPrefix,
      String createdAt,
      String revokedAt,
      String secretKey) {
    static CreatedApiKeyPayload from(CreatedApiKey created) {
      ApiKeySummary key = created.key();
      return new CreatedApiKeyPayload(
          key.id(),
          key.name(),
          key.keyPrefix(),
          iso(key.createdAt()),
          iso(key.revokedAt()),
          created.secretKey());
    }
  }
}
