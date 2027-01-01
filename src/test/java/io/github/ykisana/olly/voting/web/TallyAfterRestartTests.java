package io.github.ykisana.olly.voting.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import com.jayway.jsonpath.JsonPath;
import io.github.ykisana.olly.OllyApplication;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.RestClient;

class TallyAfterRestartTests {
  @TempDir Path data;

  @Test
  @Timeout(60)
  void aFinishedPollStillShowsItsCounts() throws Exception {
    String poll;
    try (ConfigurableApplicationContext olly = start()) {
      RestClient http = client(olly);
      String session = post(http, "/sessions", Map.of("kind", "poll"));
      poll =
          post(
              http,
              "/sessions/" + session + "/interactions",
              Map.of(
                  "kind",
                  "poll",
                  "definition",
                  Map.of("question", "Tea or coffee?", "options", List.of("Tea", "Coffee"))));
      post(http, "/interactions/" + poll + "/open", Map.of());
      http.post()
          .uri("/interactions/" + poll + "/votes")
          .contentType(APPLICATION_JSON)
          .body(
              Map.of(
                  "voteId", UUID.randomUUID(), "participantId", UUID.randomUUID(), "choice", "2"))
          .retrieve()
          .toBodilessEntity();
      post(http, "/interactions/" + poll + "/close", Map.of());
      String result = "/interactions/" + poll + "/result";
      await()
          .until(() ->
              http.get().uri(result).retrieve().toEntity(String.class).getStatusCode()
                  == HttpStatus.OK);
    }

    try (ConfigurableApplicationContext olly = start()) {
      RestClient http = client(olly);
      String tally = "/interactions/" + poll + "/tally";

      assertThat(http.get().uri(tally).retrieve().body(String.class))
          .contains("\"1\":0", "\"2\":1");
      assertThat(firstStreamed(olly, tally)).contains("\"1\":0", "\"2\":1");
    }
  }

  private ConfigurableApplicationContext start() {
    return new SpringApplicationBuilder(OllyApplication.class)
        .run(
            "--server.port=0",
            "--olly.voting.close-grace=100ms",
            "--spring.datasource.url=jdbc:h2:file:"
                + data.resolve("olly")
                + ";DB_CLOSE_ON_EXIT=FALSE");
  }

  private static RestClient client(ConfigurableApplicationContext olly) {
    String port = olly.getEnvironment().getProperty("local.server.port");
    return RestClient.builder()
        .baseUrl("http://localhost:" + port + "/api/v1")
        .defaultStatusHandler(_ -> true, (_, _) -> {})
        .build();
  }

  private static String firstStreamed(ConfigurableApplicationContext olly, String tally)
      throws Exception {
    String port = olly.getEnvironment().getProperty("local.server.port");
    URI stream = URI.create("http://localhost:" + port + "/api/v1" + tally + "/stream");
    try (HttpClient http = HttpClient.newHttpClient();
        Stream<String> lines =
            http.send(HttpRequest.newBuilder(stream).build(), BodyHandlers.ofLines()).body()) {
      return lines.filter(line -> line.startsWith("data:")).findFirst().orElseThrow();
    }
  }

  /** Returns the id in the answer. */
  private static String post(RestClient http, String path, Map<String, ?> body) {
    return JsonPath.read(
        http.post()
            .uri(path)
            .contentType(APPLICATION_JSON)
            .body(body)
            .retrieve()
            .body(String.class),
        "$.id");
  }
}
