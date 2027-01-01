package io.github.ykisana.olly.identity.security;

import graphql.ErrorClassification;
import graphql.ExecutionResult;
import graphql.GraphQLError;
import io.github.ykisana.olly.DependencyUnavailableException;
import java.util.Map;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.graphql.server.WebGraphQlInterceptor;
import org.springframework.graphql.server.WebGraphQlRequest;
import org.springframework.graphql.server.WebGraphQlResponse;
import org.springframework.graphql.server.WebSocketGraphQlRequest;
import org.springframework.graphql.server.WebSocketSessionInfo;
import org.springframework.graphql.support.DefaultExecutionGraphQlResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Checks each operation on a GraphQL WebSocket like a request, because the HTTP filter only sees
 * the socket being opened: it counts it, and refuses it if the socket's credentials aren't valid
 * anymore.
 */
@Component
class GraphQlSocketGuard implements WebGraphQlInterceptor {
  private static final GraphQLError UNAUTHORIZED =
      GraphQLError.newError()
          .errorType(ErrorType.UNAUTHORIZED)
          .message("The credentials that opened this WebSocket aren't valid anymore.")
          .build();

  private static final GraphQLError UNAVAILABLE =
      GraphQLError.newError()
          .errorType(ErrorClassification.errorClassification("SERVICE_UNAVAILABLE"))
          .message(DependencyUnavailableException.ADVICE)
          .extensions(
              Map.of("retryAfterSeconds", DependencyUnavailableException.RETRY_AFTER.toSeconds()))
          .build();

  private final RateLimits limits;
  private final Credentials credentials;

  GraphQlSocketGuard(RateLimits limits, Credentials credentials) {
    this.limits = limits;
    this.credentials = credentials;
  }

  @Override
  public Mono<WebGraphQlResponse> intercept(WebGraphQlRequest request, Chain chain) {
    if (!(request instanceof WebSocketGraphQlRequest operation)) {
      return chain.next(request);
    }
    WebSocketSessionInfo socket = operation.getSessionInfo();
    long addressWait = limits.countAddress(socket.getRemoteAddress().getHostString());
    if (addressWait > 0) {
      return Mono.just(tooFast(request, addressWait));
    }
    return socket
        .getPrincipal()
        .ofType(OllyAuthenticationToken.class)
        .map(caller -> limits.countCaller(caller.getPrincipal()))
        .defaultIfEmpty(0L)
        .flatMap(wait -> {
          if (wait > 0) {
            return Mono.just(tooFast(request, wait));
          }
          try {
            return stillValid(socket.getHeaders())
                ? chain.next(request)
                : Mono.just(refuse(request, UNAUTHORIZED));
          } catch (DependencyUnavailableException e) {
            return Mono.just(refuse(request, UNAVAILABLE));
          }
        });
  }

  private boolean stillValid(HttpHeaders headers) {
    String apiKey = headers.getFirst(OllyAuthenticationFilter.API_KEY_HEADER);
    if (apiKey != null) {
      return credentials.verify(apiKey).isPresent();
    }
    String authorization = headers.getFirst(HttpHeaders.AUTHORIZATION);
    return authorization == null
        || credentials
            .verify(
                authorization.substring(OllyAuthenticationFilter.BEARER_PREFIX.length()).strip())
            .isPresent();
  }

  private static WebGraphQlResponse tooFast(WebGraphQlRequest request, long retryAfterSeconds) {
    return refuse(
        request,
        GraphQLError.newError()
            .errorType(ErrorClassification.errorClassification("RATE_LIMITED"))
            .message("Requests are coming too fast. Try again in a moment.")
            .extensions(Map.of("retryAfterSeconds", retryAfterSeconds))
            .build());
  }

  private static WebGraphQlResponse refuse(WebGraphQlRequest request, GraphQLError error) {
    return new WebGraphQlResponse(
        new DefaultExecutionGraphQlResponse(
            request.toExecutionInput(),
            ExecutionResult.newExecutionResult().addError(error).build()));
  }
}
