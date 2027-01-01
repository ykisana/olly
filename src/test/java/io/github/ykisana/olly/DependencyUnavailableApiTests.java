package io.github.ykisana.olly;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import com.jayway.jsonpath.JsonPath;
import io.github.ykisana.olly.room.routing.RoomRouter;
import io.github.ykisana.olly.voting.ingest.VoteLog;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.web.client.RestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DependencyUnavailableApiTests {
  private static final DependencyUnavailableException OUTAGE =
      new DependencyUnavailableException("Couldn't ask", new RuntimeException("broker-7 is down"));

  @Value("${local.server.port}")
  int port;

  @MockitoSpyBean VoteLog votes;
  @MockitoSpyBean RoomRouter rooms;

  private RestClient http;

  @BeforeEach
  void setUp() {
    http =
        RestClient.builder()
            .requestFactory(new JdkClientHttpRequestFactory()) // the default one retries a 503
            .baseUrl("http://localhost:" + port)
            .defaultStatusHandler(status -> true, (request, response) -> {})
            .build();
  }

  @Test
  void asksToOpenAnInteractionAgainSoon() {
    String session = JsonPath.read(createSession("poll"), "$.id");
    Map<String, Object> definition = Map.of("question", "Tea?", "options", List.of("Yes", "No"));
    String poll =
        JsonPath.read(
            post(
                    "/api/v1/sessions/" + session + "/interactions",
                    Map.of("kind", "poll", "definition", definition))
                .getBody(),
            "$.id");
    String path = "/api/v1/interactions/" + poll;
    doThrow(OUTAGE).when(votes).open(any());

    ResponseEntity<String> rest = post(path + "/open", Map.of());
    String graphQl =
        post(
                "/graphql",
                Map.of("query", "mutation { openInteraction(id: \"" + poll + "\") { state } }"))
            .getBody();

    assertThat(rest.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    assertThat(rest.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("5");
    assertThat(rest.getBody()).contains("Temporarily unavailable").doesNotContain("broker-7");
    assertThat(JsonPath.<String>read(graphQl, "$.errors[0].extensions.classification"))
        .isEqualTo("SERVICE_UNAVAILABLE");
    assertThat(graphQl).doesNotContain("broker-7");

    reset(votes);
    ResponseEntity<String> again = post(path + "/open", Map.of());
    assertThat(JsonPath.<String>read(again.getBody(), "$.state")).isEqualTo("OPEN");
  }

  @Test
  void doesNotInviteASecondJoinWhenTheFirstMayHaveWorked() {
    String session = createSession("prompt");
    post("/api/v1/sessions/" + JsonPath.read(session, "$.id") + "/room", Map.of());
    doThrow(OUTAGE).when(rooms).route(any(), any());

    ResponseEntity<String> joined =
        post(
            "/api/v1/rooms/join",
            Map.of("joinCode", JsonPath.read(session, "$.joinCode"), "displayName", "Alice"));

    assertThat(joined.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    assertThat(joined.getBody()).contains("Check it before trying again");
  }

  private String createSession(String kind) {
    return post("/api/v1/sessions", Map.of("kind", kind)).getBody();
  }

  private ResponseEntity<String> post(String path, Map<String, Object> body) {
    return http.post()
        .uri(path)
        .contentType(APPLICATION_JSON)
        .body(body)
        .retrieve()
        .toEntity(String.class);
  }
}
