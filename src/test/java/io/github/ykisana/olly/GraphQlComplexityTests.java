package io.github.ykisana.olly;

import static org.assertj.core.api.Assertions.assertThat;

import graphql.introspection.IntrospectionQuery;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GraphQlComplexityTests {
  private static final String ID = "00000000-0000-0000-0000-00000000000a";

  @Value("${local.server.port}")
  int port;

  private RestClient http;

  @BeforeEach
  void setUp() {
    http = RestClient.create("http://localhost:" + port);
  }

  static Stream<String> ordinaryQueries() {
    return Stream.of(
        IntrospectionQuery.INTROSPECTION_QUERY,
        """
        { session(id: "ID") { id interactions { items { id kind state definition openedAt closedAt } } }
          interaction(id: "ID") { id kind state definition }
          tally(interactionId: "ID") { seq counts }
          result(interactionId: "ID") { counts winners } }
        """);
  }

  @ParameterizedTest
  @MethodSource("ordinaryQueries")
  void answersWhatAClientNeedsAtOnce(String query) {
    assertThat(send(query.replace("ID", ID)).has("errors")).isFalse();
  }

  static Stream<String> heavyOperations() {
    return Stream.of(
        "mutation " + aliases(6, "createSession(input: {kind: \"poll\"}) { id }"),
        aliases(3, "session(id: \"ID\") { interactions { items " + aliases(8, "id") + " } }"),
        "{ session(id: \"ID\") " + aliases(7, "latestInteraction { id }") + " }",
        "{ session(id: \"ID\") " + aliases(7, "interactions { nextCursor }") + " }",
        "subscription { tallyUpdated(interactionId: \"ID\") " + aliases(50, "counts") + " }");
  }

  @ParameterizedTest
  @MethodSource("heavyOperations")
  void refusesToDoTheWorkOfManyRequestsAtOnce(String operation) {
    JsonNode response = send(operation.replace("ID", ID));

    assertThat(response.at("/errors/0/extensions/classification").asString())
        .isEqualTo("ExecutionAborted");
    assertThat(response.has("data")).isFalse();
  }

  private static String aliases(int count, String field) {
    return IntStream.range(0, count)
        .mapToObj(i -> "a" + i + ": " + field)
        .collect(Collectors.joining(" ", "{ ", " }"));
  }

  private JsonNode send(String query) {
    return http.post()
        .uri("/graphql")
        .contentType(MediaType.APPLICATION_JSON)
        .accept(MediaType.APPLICATION_JSON)
        .body(Map.of("query", query))
        .retrieve()
        .body(JsonNode.class);
  }
}
