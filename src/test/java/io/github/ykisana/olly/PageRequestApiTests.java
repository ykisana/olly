package io.github.ykisana.olly;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import java.util.Map;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.web.client.RestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PageRequestApiTests {
  private static final ParameterizedTypeReference<Map<String, Object>> JSON =
      new ParameterizedTypeReference<>() {};

  @Value("${local.server.port}")
  int port;

  @ParameterizedTest
  @CsvSource({
    "limit=0,          limit: 0",
    "limit=101,        limit: 101",
    "after=page-two,   after: \"page-two\"",
    "after=01a2cb1d-bff9-79b4-a582-78645b301b5, after: \"01a2cb1d-bff9-79b4-a582-78645b301b5\"",
  })
  void refusesAPageThatDoesNotExistOnBothApis(String parameter, String argument) {
    RestClient http =
        RestClient.builder()
            .baseUrl("http://localhost:" + port)
            .defaultStatusHandler(_ -> true, (_, _) -> {})
            .build();

    Map<String, Object> rest =
        http.get().uri("/api/v1/api-keys?" + parameter).retrieve().body(JSON);
    Map<String, Object> graphQl =
        http.post()
            .uri("/graphql")
            .contentType(APPLICATION_JSON)
            .body(Map.of("query", "{ apiKeys(" + argument + ") { nextCursor } }"))
            .retrieve()
            .body(JSON);

    assertThat(rest).containsEntry("status", 400).containsEntry("title", "Invalid page");
    assertThat(graphQl.get("errors").toString())
        .contains("BAD_REQUEST")
        .contains((String) rest.get("detail"));
  }
}
