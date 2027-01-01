package io.github.ykisana.olly.voting.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import io.github.ykisana.olly.Contracts;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TallyStreamApiTests {
  private static final ParameterizedTypeReference<Map<String, Object>> JSON =
      new ParameterizedTypeReference<>() {};
  private static final Duration WAIT = Duration.ofSeconds(10);

  @Value("${local.server.port}")
  int port;

  private final HttpClient client = HttpClient.newHttpClient();
  private final JsonMapper json = JsonMapper.builder().build();
  private RestClient http;

  @BeforeEach
  void setUp() {
    http =
        RestClient.builder()
            .baseUrl("http://localhost:" + port)
            .defaultStatusHandler(status -> true, (request, response) -> {})
            .build();
  }

  @AfterEach
  void tearDown() {
    client.close();
  }

  @Test
  @Timeout(60)
  void streamsTallyUpdatesOverSse() throws Exception {
    String id = createPoll();
    open(id);

    HttpResponse<Stream<String>> response =
        client.send(
            HttpRequest.newBuilder(uri("http", "/api/v1/interactions/" + id + "/tally/stream"))
                .header("Accept", "text/event-stream")
                .build(),
            HttpResponse.BodyHandlers.ofLines());
    try (Stream<String> lines = response.body()) {
      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(response.headers().firstValue("Content-Type"))
          .hasValueSatisfying(type -> assertThat(type).startsWith("text/event-stream"));
      Iterator<String> events =
          lines.filter(line -> line.startsWith("data:")).map(line -> line.substring(5)).iterator();

      assertThat(nextUntil(events, counts("0"))).containsEntry("interactionId", id);
      vote(id, UUID.randomUUID(), "1");
      assertThat(nextUntil(events, counts("1"))).containsEntry("interactionId", id);
    }
  }

  @Test
  void streamOfUnknownInteractionIsNotFound() {
    var response =
        http.get()
            .uri("/api/v1/interactions/{id}/tally/stream", UUID.randomUUID())
            .header("Accept", "text/event-stream")
            .retrieve()
            .toEntity(String.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody()).contains("Interaction not found");
  }

  @Test
  void streamsTallyUpdatesOverAGraphQlSubscription() throws Exception {
    String id = createPoll();
    open(id);

    try (GraphQlWs ws = connect()) {
      ws.subscribe(
          "subscription($id: ID!) { tallyUpdated(interactionId: $id) { interactionId seq counts } }",
          Map.of("id", id));

      assertThat(ws.nextTallyUntil(counts("0"))).containsEntry("interactionId", id);
      vote(id, UUID.randomUUID(), "1");
      assertThat(ws.nextTallyUntil(counts("1"))).containsEntry("interactionId", id);
    }
  }

  @Test
  void subscriptionToUnknownInteractionIsNotFound() throws Exception {
    try (GraphQlWs ws = connect()) {
      ws.subscribe(
          "subscription($id: ID!) { tallyUpdated(interactionId: $id) { seq } }",
          Map.of("id", UUID.randomUUID().toString()));

      Map<String, Object> message = ws.next();
      assertThat(message).containsEntry("type", "error");
      assertThat(message.get("payload").toString()).contains("NOT_FOUND");
    }
  }

  @Test
  void aGraphQlSocketTakesEightSubscriptionsAtOnce() throws Exception {
    String id = createPoll();
    open(id);
    String query = "subscription($id: ID!) { tallyUpdated(interactionId: $id) { seq } }";

    try (GraphQlWs ws = connect()) {
      for (int i = 1; i <= 8; i++) {
        ws.subscribe("s" + i, query, Map.of("id", id));
        assertThat(ws.next()).containsEntry("id", "s" + i).containsEntry("type", "next");
      }
      ws.send(Map.of("id", "s1", "type", "complete"));
      ws.subscribe("s9", query, Map.of("id", id));
      assertThat(ws.next()).containsEntry("id", "s9").containsEntry("type", "next");

      ws.subscribe("s10", query, Map.of("id", id));
      ws.closed.get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }
  }

  private static Map<String, Object> counts(String choice1) {
    return Map.of("1", Integer.parseInt(choice1), "2", 0);
  }

  /** Reads snapshots until one has the given counts, so earlier snapshots don't fail the test. */
  @SuppressWarnings("unchecked")
  private Map<String, Object> nextUntil(Iterator<String> events, Map<String, Object> counts) {
    long deadline = System.nanoTime() + WAIT.toNanos();
    while (System.nanoTime() < deadline) {
      Map<String, Object> snapshot = json.readValue(events.next(), Map.class);
      Contracts.assertMatches(
          json.valueToTree(snapshot), "asyncapi.yaml#/components/messages/TallySnapshot/payload");
      if (counts.equals(snapshot.get("counts"))) {
        return snapshot;
      }
    }
    throw new AssertionError("No snapshot with counts " + counts);
  }

  private GraphQlWs connect() throws Exception {
    GraphQlWs ws = new GraphQlWs();
    ws.socket =
        client
            .newWebSocketBuilder()
            .subprotocols("graphql-transport-ws")
            .buildAsync(uri("ws", "/graphql"), ws)
            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
    ws.send(Map.of("type", "connection_init"));
    assertThat(ws.next()).containsEntry("type", "connection_ack");
    return ws;
  }

  /** A minimal graphql-transport-ws client. */
  private final class GraphQlWs implements WebSocket.Listener, AutoCloseable {
    private final BlockingQueue<Map<String, Object>> messages = new LinkedBlockingQueue<>();
    private final StringBuilder partial = new StringBuilder();
    private final CompletableFuture<Void> closed = new CompletableFuture<>();
    private WebSocket socket;

    void subscribe(String query, Map<String, Object> variables) {
      subscribe("1", query, variables);
    }

    void subscribe(String id, String query, Map<String, Object> variables) {
      send(
          Map.of(
              "id",
              id,
              "type",
              "subscribe",
              "payload",
              Map.of("query", query, "variables", variables)));
    }

    void send(Map<String, Object> message) {
      socket.sendText(json.writeValueAsString(message), true).join();
    }

    Map<String, Object> next() throws InterruptedException {
      Map<String, Object> message = messages.poll(WAIT.toSeconds(), TimeUnit.SECONDS);
      assertThat(message).as("message within %s", WAIT).isNotNull();
      return message;
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> nextTallyUntil(Map<String, Object> counts) throws InterruptedException {
      long deadline = System.nanoTime() + WAIT.toNanos();
      while (System.nanoTime() < deadline) {
        Map<String, Object> message = next();
        assertThat(message).containsEntry("type", "next");
        Map<String, Object> payload = (Map<String, Object>) message.get("payload");
        Map<String, Object> tally =
            (Map<String, Object>) ((Map<String, Object>) payload.get("data")).get("tallyUpdated");
        if (counts.equals(tally.get("counts"))) {
          return tally;
        }
      }
      throw new AssertionError("No tally with counts " + counts);
    }

    @Override
    @SuppressWarnings("unchecked")
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
      partial.append(data);
      if (last) {
        messages.add(json.readValue(partial.toString(), Map.class));
        partial.setLength(0);
      }
      webSocket.request(1);
      return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
      closed.complete(null);
      return null;
    }

    @Override
    public void close() {
      if (!closed.isDone()) {
        socket.sendClose(WebSocket.NORMAL_CLOSURE, "").join();
      }
    }
  }

  private URI uri(String scheme, String path) {
    return URI.create(scheme + "://localhost:" + port + path);
  }

  private String createPoll() {
    String sessionId =
        (String)
            http.post()
                .uri("/api/v1/sessions")
                .contentType(APPLICATION_JSON)
                .body(Map.of("kind", "poll"))
                .retrieve()
                .body(JSON)
                .get("id");
    return (String)
        http.post()
            .uri("/api/v1/sessions/{id}/interactions", sessionId)
            .contentType(APPLICATION_JSON)
            .body(
                Map.of(
                    "kind",
                    "poll",
                    "definition",
                    Map.of("question", "Tea or coffee?", "options", List.of("Tea", "Coffee"))))
            .retrieve()
            .body(JSON)
            .get("id");
  }

  private void open(String id) {
    http.post().uri("/api/v1/interactions/{id}/open", id).retrieve().toBodilessEntity();
  }

  private void vote(String id, UUID participant, String choice) {
    assertThat(
            http.post()
                .uri("/api/v1/interactions/{id}/votes", id)
                .contentType(APPLICATION_JSON)
                .body(
                    Map.of(
                        "voteId",
                        UUID.randomUUID(),
                        "participantId",
                        participant,
                        "choice",
                        choice))
                .retrieve()
                .toBodilessEntity()
                .getStatusCode())
        .isEqualTo(HttpStatus.ACCEPTED);
  }
}
