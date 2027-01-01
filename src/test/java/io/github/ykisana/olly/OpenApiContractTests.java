package io.github.ykisana.olly;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "olly.integration.allow-private-webhook-urls=true")
class OpenApiContractTests {
  private static final Path CONTRACT = Contracts.DIRECTORY.resolve("openapi.json");
  private static final Path SERVED = Path.of("build/openapi.json");
  private static final JsonMapper JSON =
      JsonMapper.builder()
          .enable(
              SerializationFeature.INDENT_OUTPUT, SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
          .build();

  private RestClient http;
  private JsonNode document;

  @BeforeEach
  void readDocument(@Value("${local.server.port}") int port) {
    http =
        RestClient.builder()
            .baseUrl("http://localhost:" + port)
            .defaultStatusHandler(_ -> true, (_, _) -> {})
            .build();
    document = http.get().uri("/v3/api-docs").retrieve().body(JsonNode.class);
  }

  @Test
  void theDocumentIsTheReviewedOne() throws Exception {
    Files.writeString(
        SERVED, JSON.writeValueAsString(JSON.convertValue(document, Map.class)) + "\n");

    assertThat(JSON.readTree(Files.readString(CONTRACT)))
        .as("If the API was meant to change, run: cp %s %s", SERVED, CONTRACT)
        .isEqualTo(document);
  }

  @Test
  void answersAreWhatTheDocumentSays() {
    call("listSessionKinds");
    JsonNode session = call("createSession", Map.of("kind", "poll"));
    String sessionId = session.get("id").stringValue();
    call("getSession", null, sessionId);

    call("listInteractionKinds");
    Map<String, ?> poll = Map.of("question", "Tea or coffee?", "options", List.of("Tea", "Coffee"));
    JsonNode interaction =
        call("createInteraction", Map.of("kind", "poll", "definition", poll), sessionId);
    String interactionId = interaction.get("id").stringValue();
    call("listInteractions", null, sessionId);
    call("openInteraction", null, interactionId);
    UUID participant = UUID.randomUUID();
    call(
        "castVote",
        Map.of("voteId", UUID.randomUUID(), "participantId", participant, "choice", "1"),
        interactionId);
    call("getLeaderboard", null, sessionId);
    call("closeInteraction", null, interactionId);

    call("getPrincipal");
    call("issueParticipantToken", Map.of());
    JsonNode key = call("createApiKey", Map.of("name", "contract"));
    call("revokeApiKey", null, key.get("id").stringValue());
    call("listApiKeys");
    JsonNode webhook =
        call("createWebhook", Map.of("url", "http://127.0.0.1:1/hook", "eventTypes", List.of("*")));
    String webhookId = webhook.get("id").stringValue();
    call("listWebhooks");
    call("listWebhookDeliveries", null, webhookId);
    call("deleteWebhook", null, webhookId);

    String promptId = call("createSession", Map.of("kind", "prompt")).get("id").stringValue();
    JsonNode room = call("openRoom", null, promptId);
    String roomId = room.get("roomId").stringValue();
    call("getRoom", null, roomId);
    call("joinRoom", Map.of("joinCode", room.get("joinCode"), "displayName", "Alice"));
    call("resumeRoom", Map.of("token", room.get("hostToken")), roomId);
    call("issueWsTicket", Map.of("roomId", roomId, "roomToken", room.get("hostToken")));
  }

  @Test
  void failuresAreWhatTheDocumentSays() {
    ResponseEntity<JsonNode> notFound =
        http.get()
            .uri("/api/v1/sessions/{id}", UUID.randomUUID())
            .retrieve()
            .toEntity(JsonNode.class);

    assertThat(notFound.getHeaders().getContentType())
        .isEqualTo(MediaType.APPLICATION_PROBLEM_JSON);
    Contracts.assertMatches(
        notFound.getBody(),
        "openapi.json#/components/responses/Problem/content/application~1problem+json/schema");
  }

  private JsonNode call(String operationId) {
    return call(operationId, null);
  }

  /** Calls the operation as documented, and checks its status and body. */
  private JsonNode call(String operationId, Object body, Object... pathVariables) {
    for (Map.Entry<String, JsonNode> path : document.get("paths").properties()) {
      for (Map.Entry<String, JsonNode> operation : path.getValue().properties()) {
        if (operation.getValue().get("operationId").stringValue().equals(operationId)) {
          String method = operation.getKey();
          RestClient.RequestBodySpec request =
              http.method(HttpMethod.valueOf(method.toUpperCase(Locale.ROOT)))
                  .uri(path.getKey(), pathVariables);
          if (body != null) {
            request.contentType(MediaType.APPLICATION_JSON).body(body);
          }
          ResponseEntity<JsonNode> response = request.retrieve().toEntity(JsonNode.class);

          String status = Integer.toString(response.getStatusCode().value());
          JsonNode documented = operation.getValue().get("responses").get(status);
          assertThat(documented)
              .as("%s answers %s: %s", operationId, status, response.getBody())
              .isNotNull();
          assertThat(response.hasBody()).isEqualTo(documented.has("content"));
          if (response.hasBody()) {
            Contracts.assertMatches(
                response.getBody(),
                "openapi.json#/paths/%s/%s/responses/%s/content/application~1json/schema"
                    .formatted(path.getKey().replace("/", "~1"), method, status));
          }
          return response.getBody();
        }
      }
    }
    throw new AssertionError("The document has no operation " + operationId);
  }
}
