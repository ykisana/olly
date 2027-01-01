package io.github.ykisana.olly.realtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ykisana.olly.OllyApplication;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.Banner;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

/** What clients see that makes them connect again when their instance stops. */
class LiveConnectionShutdownTests {
  private static final ParameterizedTypeReference<Map<String, Object>> JSON =
      new ParameterizedTypeReference<>() {};

  private static final Duration DRAIN = Duration.ofSeconds(2);

  private final HttpClient client = HttpClient.newHttpClient();
  private ConfigurableApplicationContext app;
  private RestClient http;
  private int port;

  @BeforeEach
  void startApplication() {
    app =
        new SpringApplicationBuilder(OllyApplication.class)
            .bannerMode(Banner.Mode.OFF)
            .registerShutdownHook(false)
            .run(
                "--server.port=0",
                "--server.address=127.0.0.1",
                "--olly.gateway.drain=" + DRAIN,
                "--spring.datasource.url=jdbc:h2:mem:live-shutdown");
    port = ((WebServerApplicationContext) app).getWebServer().getPort();
    http = RestClient.create("http://127.0.0.1:" + port);
  }

  @AfterEach
  void closeEverything() {
    app.close();
    client.close();
  }

  @Test
  void endsStreamsOfCountsOneAfterAnother() throws Exception {
    URI stream =
        URI.create(
            "http://127.0.0.1:" + port + "/api/v1/interactions/" + openPoll() + "/tally/stream");
    List<CompletableFuture<Instant>> ends = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      HttpResponse<Stream<String>> response =
          client.send(HttpRequest.newBuilder(stream).build(), HttpResponse.BodyHandlers.ofLines());
      ends.add(
          CompletableFuture.supplyAsync(
              () -> {
                response.body().forEach(_ -> {});
                return Instant.now();
              },
              Thread::startVirtualThread));
    }

    app.close();

    List<Instant> times = ends.stream().map(CompletableFuture::join).sorted().toList();
    assertThat(Duration.between(times.getFirst(), times.getLast()))
        .isGreaterThan(DRAIN.dividedBy(4));
  }

  @Test
  void closesAGraphQlSocketForARestartWithoutEndingItsSubscription() {
    Socket viewer = new Socket("/graphql", "graphql-transport-ws");
    viewer.send("{\"type\":\"connection_init\"}");
    viewer.send(
        """
        {"type":"subscribe","id":"1","payload":{
          "query":"subscription { tallyUpdated(interactionId: \\"%s\\") { counts } }"}}\
        """
            .formatted(openPoll()));
    await().until(() -> viewer.received("\"type\":\"next\""));

    app.close();

    assertThat(viewer.closed).succeedsWithin(Duration.ofSeconds(5)).isEqualTo(1012);
    assertThat(viewer.frames).noneMatch(frame -> frame.contains("\"complete\""));
  }

  @Test
  void tellsAPlayerToReconnect() {
    Map<String, Object> room =
        post("/api/v1/sessions/" + createSession("prompt") + "/room", Map.of());
    Socket host = new Socket("/ws/rooms/" + room.get("roomId"));
    host.send("{\"type\":\"hello\",\"token\":\"" + room.get("hostToken") + "\"}");
    await().until(() -> host.received("\"type\":\"view\""));

    app.close();

    assertThat(host.closed).succeedsWithin(Duration.ofSeconds(5)).isEqualTo(1001);
    assertThat(host.frames.getLast()).contains("\"reconnect\"", "\"server_shutdown\"");
  }

  private String openPoll() {
    Map<String, Object> interaction =
        post(
            "/api/v1/sessions/" + createSession("poll") + "/interactions",
            Map.of(
                "kind",
                "poll",
                "definition",
                Map.of("question", "Tea or coffee?", "options", List.of("Tea", "Coffee"))));
    post("/api/v1/interactions/" + interaction.get("id") + "/open", Map.of());
    return (String) interaction.get("id");
  }

  private String createSession(String kind) {
    return (String) post("/api/v1/sessions", Map.of("kind", kind)).get("id");
  }

  private Map<String, Object> post(String path, Map<String, Object> body) {
    return http.post()
        .uri(path)
        .contentType(MediaType.APPLICATION_JSON)
        .body(body)
        .retrieve()
        .body(JSON);
  }

  private final class Socket implements WebSocket.Listener {
    private final List<String> frames = new CopyOnWriteArrayList<>();
    private final CompletableFuture<Integer> closed = new CompletableFuture<>();
    private final StringBuilder partial = new StringBuilder();
    private final WebSocket socket;

    Socket(String path, String... protocols) {
      WebSocket.Builder builder = client.newWebSocketBuilder();
      if (protocols.length > 0) {
        builder.subprotocols(protocols[0]);
      }
      socket = builder.buildAsync(URI.create("ws://127.0.0.1:" + port + path), this).join();
    }

    void send(String frame) {
      socket.sendText(frame, true).join();
    }

    boolean received(String part) {
      return frames.stream().anyMatch(frame -> frame.contains(part));
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
      partial.append(data);
      if (last) {
        frames.add(partial.toString());
        partial.setLength(0);
      }
      webSocket.request(1);
      return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
      closed.complete(statusCode);
      return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
      closed.completeExceptionally(error);
    }
  }
}
