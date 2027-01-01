package io.github.ykisana.olly.identity.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import io.github.ykisana.olly.identity.ApiKeyService;
import io.github.ykisana.olly.identity.CreatedApiKey;
import io.github.ykisana.olly.identity.Tenant;
import io.github.ykisana.olly.identity.TenantScope;
import io.github.ykisana.olly.identity.TenantService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {"olly.auth.anonymous.enabled=false", "olly.limits.per-participant=100"})
class GraphQlAuthorizationTests {
  private static final String ID = "00000000-0000-0000-0000-00000000000a";
  private static final String OTHER_ID = "00000000-0000-0000-0000-00000000000b";

  /** Only hosts may call these. */
  private static final Map<String, String> HOST_OPERATIONS =
      Map.ofEntries(
          Map.entry("apiKeys", "query { apiKeys { nextCursor } }"),
          Map.entry("apiKey", "query { apiKey(id: '%s') { id } }"),
          Map.entry("createApiKey", "mutation { createApiKey(input: {name: 'k'}) { id } }"),
          Map.entry("revokeApiKey", "mutation { revokeApiKey(id: '%s') { id } }"),
          Map.entry("webhooks", "query { webhooks { nextCursor } }"),
          Map.entry("webhook", "query { webhook(id: '%s') { id } }"),
          Map.entry(
              "webhookDeliveries", "query { webhookDeliveries(webhookId: '%s') { nextCursor } }"),
          Map.entry(
              "createWebhook",
              "mutation { createWebhook(input: {url: 'https://example.com/', eventTypes: ['*']})"
                  + " { id } }"),
          Map.entry(
              "updateWebhook",
              "mutation { updateWebhook(id: '%s', input: {enabled: false}) { id } }"),
          Map.entry("deleteWebhook", "mutation { deleteWebhook(id: '%s') }"),
          Map.entry("createSession", "mutation { createSession(input: {kind: 'poll'}) { id } }"),
          Map.entry(
              "createInteraction",
              "mutation { createInteraction(input: {sessionId: '%s', kind: 'poll', definition: {}})"
                  + " { id } }"),
          Map.entry("openInteraction", "mutation { openInteraction(id: '%s') { id } }"),
          Map.entry("closeInteraction", "mutation { closeInteraction(id: '%s') { id } }"),
          Map.entry("openRoom", "mutation { openRoom(sessionId: '%s') { roomId } }"));

  /** Participants may call these too. */
  private static final Map<String, String> AUDIENCE_OPERATIONS =
      Map.ofEntries(
          Map.entry("session", "query { session(id: '%s') { id } }"),
          Map.entry("sessionByJoinCode", "query { sessionByJoinCode(code: 'ABCDEF') { id } }"),
          Map.entry("sessionKinds", "query { sessionKinds { __typename } }"),
          Map.entry("interaction", "query { interaction(id: '%s') { id } }"),
          Map.entry("interactionKinds", "query { interactionKinds { __typename } }"),
          Map.entry("tally", "query { tally(interactionId: '%s') { __typename } }"),
          Map.entry("result", "query { result(interactionId: '%s') { __typename } }"),
          Map.entry("leaderboard", "query { leaderboard(sessionId: '%s') { __typename } }"),
          Map.entry("room", "query { room(id: '%s') { __typename } }"),
          Map.entry("roomBySession", "query { roomBySession(sessionId: '%s') { __typename } }"),
          Map.entry("roomView", "query { roomView(roomId: '%s', token: 't') { __typename } }"),
          Map.entry(
              "joinRoom",
              "mutation { joinRoom(input: {joinCode: 'ABCDEF', displayName: 'Ada'})"
                  + " { __typename } }"),
          Map.entry(
              "resumeRoom", "mutation { resumeRoom(roomId: '%s', token: 't') { __typename } }"),
          Map.entry(
              "sendRoomInput",
              "mutation { sendRoomInput(input: {roomId: '%s', token: 't', inputId: '%s', kind: 'submit'})"
                  + " { __typename } }"),
          Map.entry("castVote", castVote(ID)));

  @Value("${local.server.port}")
  int port;

  @Autowired TenantService tenants;
  @Autowired ApiKeyService apiKeys;
  @Autowired JsonMapper json;

  private RestClient http;
  private CreatedApiKey host;
  private String participantToken;

  @BeforeEach
  void signInAParticipant() {
    http = RestClient.create("http://localhost:" + port);
    Tenant tenant =
        tenants.create("gql-" + UUID.randomUUID().toString().substring(0, 8), "GraphQL");
    host = apiKeys.createForTenant(tenant.getId(), "Host");
    participantToken =
        JsonPath.read(
            http.post()
                .uri("/api/v1/auth/participant-token")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + host.secretKey())
                .contentType(APPLICATION_JSON)
                .body(Map.of("participantId", ID))
                .retrieve()
                .body(String.class),
            "$.token");
  }

  @Test
  void everyOperationIsKnownToBeForHostsOrForTheAudience() {
    List<String> operations =
        post("{ __schema { queryType { ...names } mutationType { ...names } } }"
                + " fragment names on __Type { fields(includeDeprecated: true) { name } }")
            .read("$.data.__schema.*.fields[*].name");

    assertThat(operations)
        .containsExactlyInAnyOrderElementsOf(
            Stream.of(HOST_OPERATIONS, AUDIENCE_OPERATIONS)
                .flatMap(o -> o.keySet().stream())
                .toList());
  }

  @Test
  void participantsMayOnlyCallAudienceOperations() {
    HOST_OPERATIONS.forEach((name, document) ->
        assertThat(forbiddenFields(post(document))).as(name).containsExactly(name));
    AUDIENCE_OPERATIONS.forEach(
        (name, document) -> assertThat(forbiddenFields(post(document))).as(name).isEmpty());
  }

  @Test
  void webSocketOperationsKeepTheParticipantsIdentity() throws Exception {
    BlockingQueue<String> messages = new LinkedBlockingQueue<>();
    WebSocket socket = connect(participantToken, messages);

    assertThat(forbiddenFields(send(socket, messages, HOST_OPERATIONS.get("createSession"))))
        .containsExactly("createSession");
    assertThat(forbiddenFields(send(socket, messages, castVote(OTHER_ID))))
        .containsExactly("castVote");
    assertThat(forbiddenFields(send(socket, messages, castVote(ID)))).isEmpty();
    socket.abort();
  }

  @Test
  void anOpenWebSocketCantGoOnUsingARevokedKey() throws Exception {
    BlockingQueue<String> messages = new LinkedBlockingQueue<>();
    WebSocket socket = connect(host.secretKey(), messages);
    String createSession = HOST_OPERATIONS.get("createSession");
    assertThat(send(socket, messages, createSession).<String>read("$.data.createSession.id"))
        .isNotNull();

    try (TenantScope.Handle _ = TenantScope.bind(host.key().tenantId())) {
      apiKeys.revoke(host.key().id());
    }

    assertThat(
            send(socket, messages, createSession)
                .<List<String>>read("$.errors[*].extensions.classification"))
        .containsExactly("UNAUTHORIZED");
    socket.abort();
  }

  private WebSocket connect(String token, BlockingQueue<String> messages) throws Exception {
    WebSocket socket =
        HttpClient.newHttpClient()
            .newWebSocketBuilder()
            .subprotocols("graphql-transport-ws")
            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
            .buildAsync(
                URI.create("ws://localhost:" + port + "/graphql"),
                new WebSocket.Listener() {
                  @Override
                  public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
                    messages.add(data.toString());
                    return WebSocket.Listener.super.onText(ws, data, last);
                  }
                })
            .get(10, TimeUnit.SECONDS);
    socket.sendText("{\"type\":\"connection_init\"}", true).join();
    assertThat(messages.poll(10, TimeUnit.SECONDS)).contains("connection_ack");
    return socket;
  }

  private static String castVote(String participantId) {
    return "mutation { castVote(input: {interactionId: '%s', voteId: '%s', participantId: '"
        + participantId
        + "', choice: '1'}) { __typename } }";
  }

  private DocumentContext post(String document) {
    DocumentContext response =
        JsonPath.parse(
            http.post()
                .uri("/graphql")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + participantToken)
                .contentType(APPLICATION_JSON)
                .body(Map.of("query", withIds(document)))
                .retrieve()
                .body(String.class));
    assertThat(
            response.<List<Object>>read(
                "$..errors[?(@.extensions.classification == 'ValidationError')]"))
        .as("%s is a valid document", document)
        .isEmpty();
    return response;
  }

  /** Runs one operation over the socket and returns its result. */
  private DocumentContext send(WebSocket socket, BlockingQueue<String> messages, String document)
      throws InterruptedException {
    Map<String, Object> subscribe =
        Map.of("id", "1", "type", "subscribe", "payload", Map.of("query", withIds(document)));
    socket.sendText(json.writeValueAsString(subscribe), true).join();
    DocumentContext result = JsonPath.parse(messages.poll(10, TimeUnit.SECONDS));
    assertThat(messages.poll(10, TimeUnit.SECONDS)).contains("complete");
    return JsonPath.parse(result.<Map<String, Object>>read("$.payload"));
  }

  private static String withIds(String document) {
    return document.replace("%s", ID).replace('\'', '"');
  }

  private static List<String> forbiddenFields(DocumentContext response) {
    return response.read("$..errors[?(@.extensions.classification == 'FORBIDDEN')].path[0]");
  }
}
