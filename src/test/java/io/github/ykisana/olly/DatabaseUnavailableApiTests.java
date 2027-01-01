package io.github.ykisana.olly;

import static java.util.concurrent.CompletableFuture.supplyAsync;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.is;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import io.github.ykisana.olly.identity.ApiKeyService;
import io.github.ykisana.olly.identity.ParticipantTokenService;
import io.github.ykisana.olly.identity.TenantContext;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.web.client.RestClient;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext
class DatabaseUnavailableApiTests {
  @Autowired PostgreSQLContainer postgres;
  @Autowired ApiKeyService apiKeys;
  @Autowired ParticipantTokenService participantTokens;

  @Test
  void asksToTryAgainSoon(@Value("${local.server.port}") int port) throws Exception {
    RestClient http =
        RestClient.builder()
            .requestFactory(new JdkClientHttpRequestFactory()) // the default one retries a 503
            .baseUrl("http://localhost:" + port)
            .defaultStatusHandler(_ -> true, (_, _) -> {})
            .build();
    String key = apiKeys.createForTenant(TenantContext.DEFAULT_TENANT_ID, "Host").secretKey();
    String token = participantTokens.issue(UUID.randomUUID()).token();
    BlockingQueue<String> messages = new LinkedBlockingQueue<>();
    WebSocket socket = openGraphQl(port, token, messages);
    CompletableFuture<ResponseEntity<String>> unfinished;
    CompletableFuture<ResponseEntity<String>> unchecked;
    try (Connection lock = postgres.createConnection("")) {
      lock.setAutoCommit(false);
      lock.createStatement().execute("LOCK TABLE sessions, tenants");
      unfinished = supplyAsync(() -> createSession(http));
      unchecked = supplyAsync(() -> listKinds(http, token));
      await().until(() -> waitingForLock(lock), is(2));
      postgres.stop();
    }

    assertThat(unfinished.get(10, TimeUnit.SECONDS))
        .as("in the middle of a transaction")
        .satisfies(DatabaseUnavailableApiTests::saysTryAgain);
    assertThat(unchecked.get(10, TimeUnit.SECONDS))
        .as("in the middle of checking a token")
        .satisfies(DatabaseUnavailableApiTests::saysTryAgain);
    assertThat(
            http.get()
                .uri("/api/v1/sessions/" + UUID.randomUUID())
                .retrieve()
                .toEntity(String.class))
        .satisfies(DatabaseUnavailableApiTests::saysTryAgain);
    assertThat(createSession(http))
        .as("in a transaction")
        .satisfies(DatabaseUnavailableApiTests::saysTryAgain);
    assertThat(
            http.get()
                .uri("/api/v1/session-kinds")
                .header("X-Api-Key", key)
                .retrieve()
                .toEntity(String.class))
        .as("while checking a key")
        .satisfies(DatabaseUnavailableApiTests::saysTryAgain);
    assertThat(listKinds(http, token))
        .as("while checking a token")
        .satisfies(DatabaseUnavailableApiTests::saysTryAgain);
    String graphQl =
        http.post()
            .uri("/graphql")
            .contentType(APPLICATION_JSON)
            .body(Map.of("query", "mutation { createSession(input: {kind: \"poll\"}) { id } }"))
            .retrieve()
            .body(String.class);
    assertThat(graphQl).contains("SERVICE_UNAVAILABLE", "\"retryAfterSeconds\":5");
    socket.sendText(
        """
        {"id": "1", "type": "subscribe", "payload": {"query": "{ __typename }"}}
        """,
        true);
    assertThat(messages.poll(20, TimeUnit.SECONDS))
        .as("while checking the token of an open socket")
        .contains("SERVICE_UNAVAILABLE", "\"retryAfterSeconds\":5");
    socket.abort();
  }

  private static ResponseEntity<String> createSession(RestClient http) {
    return http.post()
        .uri("/api/v1/sessions")
        .contentType(APPLICATION_JSON)
        .body(Map.of("kind", "poll"))
        .retrieve()
        .toEntity(String.class);
  }

  private static ResponseEntity<String> listKinds(RestClient http, String token) {
    return http.get()
        .uri("/api/v1/session-kinds")
        .header("Authorization", "Bearer " + token)
        .retrieve()
        .toEntity(String.class);
  }

  private static int waitingForLock(Connection connection) throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet waiting =
            statement.executeQuery("SELECT count(*) FROM pg_locks WHERE NOT granted")) {
      waiting.next();
      return waiting.getInt(1);
    }
  }

  private static WebSocket openGraphQl(int port, String token, BlockingQueue<String> messages)
      throws Exception {
    WebSocket socket =
        HttpClient.newHttpClient()
            .newWebSocketBuilder()
            .subprotocols("graphql-transport-ws")
            .header("Authorization", "Bearer " + token)
            .buildAsync(
                URI.create("ws://localhost:" + port + "/graphql"),
                new WebSocket.Listener() {
                  @Override
                  public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
                    if (!data.toString().contains("\"ping\"")) {
                      messages.add(data.toString());
                    }
                    return WebSocket.Listener.super.onText(ws, data, last);
                  }
                })
            .get(10, TimeUnit.SECONDS);
    socket.sendText("{\"type\": \"connection_init\"}", true).join();
    assertThat(messages.poll(10, TimeUnit.SECONDS)).contains("connection_ack");
    return socket;
  }

  private static void saysTryAgain(ResponseEntity<String> response) {
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    assertThat(response.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("5");
    assertThat(response.getBody()).contains("Temporarily unavailable");
  }
}
