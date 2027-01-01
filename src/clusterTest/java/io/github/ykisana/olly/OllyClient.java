package io.github.ykisana.olly;

import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import java.util.stream.Stream;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Uses Olly's API as a client that tries again when Olly asks it to. */
final class OllyClient {
  /** No answer from a node, or one that says to try again. */
  private static final Set<Integer> TRY_AGAIN = Set.of(502, 503, 504);

  private static final JsonMapper json = new JsonMapper();

  private final HttpClient http =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
  private final URI api;

  OllyClient(String url) {
    this.api = URI.create(url + "/api/v1/");
  }

  /** Sends a request that's safe to repeat until it's answered. */
  JsonNode send(HttpRequest.Builder request) {
    return untilAnswered(() -> trySend(request));
  }

  static <T> T untilAnswered(Callable<Optional<T>> attempt) {
    return await()
        .atMost(Duration.ofSeconds(45))
        .pollDelay(Duration.ZERO)
        .pollInterval(Duration.ofMillis(200))
        .until(attempt, Optional::isPresent)
        .orElseThrow();
  }

  /** Sends a request once, and returns nothing if it's unknown whether Olly did it. */
  Optional<JsonNode> trySend(HttpRequest.Builder request, Integer... alsoUnknown)
      throws InterruptedException {
    HttpResponse<String> response;
    try {
      response =
          http.send(request.timeout(Duration.ofSeconds(30)).build(), BodyHandlers.ofString());
    } catch (IOException e) {
      return Optional.empty();
    }
    int status = response.statusCode();
    if (TRY_AGAIN.contains(status) || Set.of(alsoUnknown).contains(status)) {
      return Optional.empty();
    }
    if (status >= 300) {
      throw new AssertionError(response + " " + response.body());
    }
    return Optional.of(json.readTree(response.body().isEmpty() ? "null" : response.body()));
  }

  HttpRequest.Builder get(String path) {
    return HttpRequest.newBuilder(api.resolve(path));
  }

  HttpRequest.Builder post(String path, Map<String, ?> body) {
    return get(path)
        .header("Content-Type", "application/json")
        .POST(BodyPublishers.ofString(json.writeValueAsString(body)));
  }

  /** Follows a stream of server-sent events until it ends. */
  void follow(String path, Consumer<JsonNode> listener) throws IOException, InterruptedException {
    HttpResponse<Stream<String>> response = http.send(get(path).build(), BodyHandlers.ofLines());
    try (Stream<String> lines = response.body()) {
      if (response.statusCode() == 200) {
        lines
            .filter(line -> line.startsWith("data:"))
            .forEach(line -> listener.accept(json.readTree(line.substring(5))));
      }
    }
  }

  static String newId() {
    return UUID.randomUUID().toString();
  }
}
