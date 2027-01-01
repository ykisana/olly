package io.github.ykisana.olly;

import graphql.analysis.FieldComplexityEnvironment;
import graphql.analysis.MaxQueryComplexityInstrumentation;
import graphql.introspection.Introspection;
import graphql.scalars.ExtendedScalars;
import graphql.schema.GraphQLList;
import graphql.schema.GraphQLNamedType;
import graphql.schema.GraphQLScalarType;
import graphql.schema.GraphQLTypeUtil;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.boot.graphql.autoconfigure.GraphQlCorsProperties;
import org.springframework.boot.graphql.autoconfigure.GraphQlProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.graphql.execution.RuntimeWiringConfigurer;
import org.springframework.graphql.server.WebGraphQlHandler;
import org.springframework.graphql.server.webmvc.GraphQlWebSocketHandler;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
class GraphQlConfiguration {
  /** Enough for five root fields, each of which does what a REST request of its own would. */
  private static final int MAX_COMPLEXITY = 500;

  private static final int ROOT_FIELD_COMPLEXITY = 90;

  /** Fields below the root that each run a database query, and what that costs. */
  private static final Set<String> QUERIED_FIELDS =
      Set.of("Session.interactions", "Session.latestInteraction");

  private static final int QUERIED_FIELD_COMPLEXITY = 60;
  private static final int EXPECTED_REPEATS = 10;
  private static final int MAX_SUBSCRIPTIONS_PER_SOCKET = 8;
  private static final Pattern UUID_FORMAT =
      Pattern.compile("[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}");

  /**
   * Every id is a UUID. Left to its own, Spring would take an empty one for null, and Java would
   * read different short ones as the same UUID.
   */
  @Bean
  RuntimeWiringConfigurer scalars() {
    GraphQLScalarType id = ExtendedScalars.newRegexScalar("ID").addPattern(UUID_FORMAT).build();
    // Strict mode is off for a moment, because it doesn't let anyone replace a standard type.
    return wiring ->
        wiring.scalar(ExtendedScalars.Json).strictMode(false).scalar(id).strictMode(true);
  }

  @Bean
  MaxQueryComplexityInstrumentation complexityLimit(MeterRegistry meters) {
    Counter rejected =
        Counter.builder("olly.limits.rejected")
            .description("Requests refused because they were too many or asked for too much")
            .tag("limit", "complexity")
            .register(meters);
    return new MaxQueryComplexityInstrumentation(
        MAX_COMPLEXITY,
        GraphQlConfiguration::complexity,
        _ -> {
          rejected.increment();
          return true;
        });
  }

  private static int complexity(FieldComplexityEnvironment field, int children) {
    return ownComplexity(field) + (isRepeated(field) ? EXPECTED_REPEATS * children : children);
  }

  private static int ownComplexity(FieldComplexityEnvironment field) {
    if (field.getParentEnvironment() == null) {
      return ROOT_FIELD_COMPLEXITY;
    }
    String name = field.getParentType().getName() + "." + field.getFieldDefinition().getName();
    return QUERIED_FIELDS.contains(name) ? QUERIED_FIELD_COMPLEXITY : 1;
  }

  /** Whether the field's selection is answered for each item of a list, or with every update. */
  private static boolean isRepeated(FieldComplexityEnvironment field) {
    GraphQLNamedType parent = field.getParentType();
    if (Introspection.isIntrospectionTypes(parent)) {
      return false;
    }
    return parent.getName().equals("Subscription")
        || GraphQLTypeUtil.unwrapNonNull(field.getFieldDefinition().getType())
            instanceof GraphQLList;
  }

  /** Spring Boot's own handler takes any number of subscriptions. */
  @Bean
  GraphQlWebSocketHandler graphQlWebSocketHandler(
      WebGraphQlHandler handler,
      GraphQlProperties graphQl,
      GraphQlCorsProperties cors,
      JsonMapper json) {
    return GraphQlWebSocketHandler.builder(
            handler,
            new JacksonJsonHttpMessageConverter(json),
            graphQl.getWebsocket().getConnectionInitTimeout())
        .keepAliveDuration(graphQl.getWebsocket().getKeepAlive())
        .corsConfiguration(cors.toCorsConfiguration())
        .maxSubscriptionsPerSession(MAX_SUBSCRIPTIONS_PER_SOCKET)
        .build();
  }
}
