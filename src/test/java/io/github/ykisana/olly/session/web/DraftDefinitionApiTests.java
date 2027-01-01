package io.github.ykisana.olly.session.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import com.jayway.jsonpath.JsonPath;
import io.github.ykisana.olly.identity.ApiKeyService;
import io.github.ykisana.olly.identity.TenantService;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.web.client.RestClient;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "olly.auth.anonymous.enabled=false")
class DraftDefinitionApiTests {
  private static final String QUESTION = "Largest planet?";

  @Value("${local.server.port}")
  int port;

  @Autowired TenantService tenants;
  @Autowired ApiKeyService apiKeys;

  private RestClient http;
  private String host;
  private String participant;
  private String session;
  private String quiz;

  @BeforeEach
  void draftAQuizQuestion() {
    http = RestClient.create("http://localhost:" + port);
    UUID tenant = tenants.create("draft-" + UUID.randomUUID(), "Drafts").getId();
    host = apiKeys.createForTenant(tenant, "Host").secretKey();
    participant =
        JsonPath.read(
            post("/api/v1/auth/participant-token", Map.of("participantId", UUID.randomUUID())),
            "$.token");
    session = JsonPath.read(post("/api/v1/sessions", Map.of("kind", "quiz")), "$.id");
    quiz =
        JsonPath.read(
            post(
                "/api/v1/sessions/" + session + "/interactions",
                Map.of(
                    "kind",
                    "quiz",
                    "definition",
                    Map.of(
                        "question",
                        QUESTION,
                        "options",
                        List.of("Mars", "Jupiter"),
                        "correctOption",
                        "2"))),
            "$.id");
  }

  @Test
  void participantsSeeAQuestionOnlyOnceItOpens() {
    assertThat(definitionsSeenBy(host)).hasSize(4).allSatisfy(this::hasTheQuestion);
    assertThat(definitionsSeenBy(participant)).hasSize(4).allMatch(Map::isEmpty);

    post("/api/v1/interactions/" + quiz + "/open", Map.of());

    assertThat(definitionsSeenBy(participant)).hasSize(4).allSatisfy(this::hasTheQuestion);
  }

  private void hasTheQuestion(Map<String, Object> definition) {
    assertThat(definition).containsEntry("question", QUESTION);
  }

  /** Reads the definition in every way the API offers. */
  private List<Map<String, Object>> definitionsSeenBy(String credential) {
    String query =
        """
        { interaction(id: "%s") { definition } session(id: "%s") { interactions { items { definition } } } }
        """
            .formatted(quiz, session);
    String graphQl =
        http.post()
            .uri("/graphql")
            .headers(headers -> headers.setBearerAuth(credential))
            .contentType(APPLICATION_JSON)
            .body(Map.of("query", query))
            .retrieve()
            .body(String.class);
    return List.of(
        JsonPath.read(get("/api/v1/interactions/" + quiz, credential), "$.definition"),
        JsonPath.read(
            get("/api/v1/sessions/" + session + "/interactions", credential),
            "$.items[0].definition"),
        JsonPath.read(graphQl, "$.data.interaction.definition"),
        JsonPath.read(graphQl, "$.data.session.interactions.items[0].definition"));
  }

  private String get(String path, String credential) {
    return http.get()
        .uri(path)
        .headers(headers -> headers.setBearerAuth(credential))
        .retrieve()
        .body(String.class);
  }

  private String post(String path, Map<String, Object> body) {
    return http.post()
        .uri(path)
        .headers(headers -> headers.setBearerAuth(host))
        .contentType(APPLICATION_JSON)
        .body(body)
        .retrieve()
        .body(String.class);
  }
}
