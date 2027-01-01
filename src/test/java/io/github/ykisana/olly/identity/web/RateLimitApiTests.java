package io.github.ykisana.olly.identity.web;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.ykisana.olly.identity.ApiKeyService;
import io.github.ykisana.olly.identity.ParticipantTokenService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "olly.limits.per-ip=2",
      "olly.limits.per-participant=1",
      "olly.limits.per-caller=1",
      "olly.auth.participant-jwt.secret=test-participant-jwt-secret-key-0123456789",
      "olly.auth.allowed-origins=https://embed.example.test",
      "server.request.header.forwarded.strategy=web-server"
    })
class RateLimitApiTests {
  private static final String ORIGIN = "https://embed.example.test";
  private static final String ME = "/api/v1/auth/me";
  private static final AtomicInteger ADDRESSES = new AtomicInteger();

  @Value("${local.server.port}")
  int port;

  @Autowired ApiKeyService apiKeys;
  @Autowired ParticipantTokenService participantTokens;

  private RestClient http;

  @BeforeEach
  void setUp() {
    http =
        RestClient.builder()
            .baseUrl("http://localhost:" + port)
            .requestFactory(new JdkClientHttpRequestFactory()) // the default one retries a 429
            .defaultHeader(HttpHeaders.ORIGIN, ORIGIN)
            .defaultStatusHandler(status -> true, (request, response) -> {})
            .build();
  }

  @Test
  void tellsABrowserWhenToTryAgainWithoutCheckingItsCredentials() {
    ResponseEntity<String> refused = firstRefused(() -> get(ME, "192.0.2.1", "not-a-token"));

    assertThat(refused.getHeaders().getContentType()).isEqualTo(MediaType.APPLICATION_PROBLEM_JSON);
    assertThat(refused.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("1");
    assertThat(refused.getHeaders().getAccessControlAllowOrigin()).isEqualTo(ORIGIN);
    assertThat(refused.getHeaders().getAccessControlExposeHeaders())
        .contains(HttpHeaders.RETRY_AFTER);
  }

  @Test
  void countsEachIpv4AddressByItself() {
    firstRefused(() -> get(ME, "198.51.100.1", null));

    assertThat(get(ME, "198.51.100.2", null).getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  @Test
  void countsTheAddressesOfAnIpv6NetworkTogether() {
    AtomicInteger host = new AtomicInteger();
    firstRefused(() -> get(ME, "2001:db8::" + host.incrementAndGet(), null));

    assertThat(get(ME, "2001:db8:0:1::1", null).getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  @Test
  void countsEachParticipantAndApiKeyFromEveryAddress() {
    String participant = participantTokens.issue(UUID.randomUUID()).token();
    String otherParticipant = participantTokens.issue(UUID.randomUUID()).token();
    String apiKey = apiKeys.create("limited").secretKey();
    String otherApiKey = apiKeys.create("other").secretKey();

    firstRefused(() -> get(ME, newAddress(), participant));
    firstRefused(() -> get(ME, newAddress(), apiKey));

    assertThat(get(ME, newAddress(), otherParticipant).getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(get(ME, newAddress(), otherApiKey).getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  @ParameterizedTest
  @ValueSource(strings = {"/actuator/health/liveness", "/actuator/health/readiness"})
  void keepsAnsweringProbesFromAnAddressThatSendsTooMuch(String probe) {
    firstRefused(() -> get(ME, "192.0.2.2", null));

    assertThat(Stream.generate(() -> get(probe, "192.0.2.2", null)).limit(10))
        .allMatch(response -> response.getStatusCode() == HttpStatus.OK);
  }

  @ParameterizedTest
  @ValueSource(strings = {"/actuator/health", "/actuator/health/"})
  void limitsTheHealthCheckThatAsksEveryDependency(String health) {
    firstRefused(() -> get(health, "192.0.2.3", null));
  }

  @Test
  void countsOperationsOnAGraphQlSocketLikeRequests() {
    try (GraphQlSocket socket = new GraphQlSocket("192.0.2.4", null)) {
      assertThat(socket.firstRefused())
          .contains("\"classification\":\"RATE_LIMITED\"", "\"retryAfterSeconds\":1");
    }
  }

  @Test
  void countsAParticipantsOperationsOnAGraphQlSocket() {
    try (GraphQlSocket socket = new GraphQlSocket("192.0.2.5", newParticipant())) {
      socket.firstRefused();
    }

    assertThat(get(ME, "192.0.2.5", null).getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  @Test
  void countsNothingAgainstAParticipantWhoseAddressSendsTooMuch() {
    String participant = newParticipant();
    try (GraphQlSocket socket = new GraphQlSocket("192.0.2.6", participant)) {
      firstRefused(() -> get(ME, "192.0.2.6", null));
      for (int i = 0; i < 10; i++) {
        socket.execute();
      }
    }

    assertThat(get(ME, newAddress(), participant).getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  private String newParticipant() {
    return participantTokens.issue(UUID.randomUUID()).token();
  }

  private static String newAddress() {
    return "203.0.113." + ADDRESSES.incrementAndGet();
  }

  /** The limits of this test let 4 or 8 requests through at once, and then 1 or 2 a second. */
  private static ResponseEntity<String> firstRefused(Supplier<ResponseEntity<String>> request) {
    return Stream.generate(request)
        .limit(50)
        .filter(response -> response.getStatusCode() == HttpStatus.TOO_MANY_REQUESTS)
        .findFirst()
        .orElseThrow(() -> new AssertionError("No request was refused"));
  }

  private ResponseEntity<String> get(String path, String address, String token) {
    return http.get()
        .uri(path)
        .header("X-Forwarded-For", address)
        .headers(headers -> {
          if (token != null) {
            headers.setBearerAuth(token);
          }
        })
        .retrieve()
        .toEntity(String.class);
  }

  private final class GraphQlSocket implements WebSocket.Listener, AutoCloseable {
    private final HttpClient client = HttpClient.newHttpClient();
    private final BlockingQueue<String> messages = new LinkedBlockingQueue<>();
    private final WebSocket socket;

    GraphQlSocket(String address, String token) {
      WebSocket.Builder builder =
          client
              .newWebSocketBuilder()
              .subprotocols("graphql-transport-ws")
              .header("X-Forwarded-For", address);
      if (token != null) {
        builder.header(HttpHeaders.AUTHORIZATION, "Bearer " + token);
      }
      socket = builder.buildAsync(URI.create("ws://localhost:" + port + "/graphql"), this).join();
      send("{\"type\":\"connection_init\"}");
      assertThat(next()).contains("connection_ack");
    }

    /** Runs a query and returns its result. */
    String execute() {
      send("{\"id\":\"1\",\"type\":\"subscribe\",\"payload\":{\"query\":\"{ __typename }\"}}");
      String result = next();
      assertThat(next()).contains("complete");
      return result;
    }

    String firstRefused() {
      return Stream.generate(this::execute)
          .limit(50)
          .filter(result -> result.contains("errors"))
          .findFirst()
          .orElseThrow(() -> new AssertionError("No operation was refused"));
    }

    private void send(String message) {
      socket.sendText(message, true).join();
    }

    private String next() {
      try {
        return messages.poll(10, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        throw new AssertionError(e);
      }
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
      messages.add(data.toString());
      webSocket.request(1);
      return null;
    }

    @Override
    public void close() {
      socket.abort();
      client.close();
    }
  }
}
