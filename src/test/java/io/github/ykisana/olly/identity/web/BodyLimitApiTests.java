package io.github.ykisana.olly.identity.web;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublisher;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class BodyLimitApiTests {
  @Value("${local.server.port}")
  int port;

  @ParameterizedTest
  @CsvSource({"65536, false, 201", "65537, false, 413", "65536, true, 201", "65537, true, 413"})
  void takesBodiesOfUpTo64KiB(int bytes, boolean chunked, int status) throws Exception {
    String body = "{\"kind\":\"poll\"" + " ".repeat(bytes - 15) + "}";

    assertThat(send("POST", "application/json", body, chunked).statusCode()).isEqualTo(status);
  }

  @Test
  void refusesLargeFormsToo() throws Exception {
    HttpResponse<String> response =
        send("PUT", "application/x-www-form-urlencoded", "a".repeat(65537), true);

    assertThat(response.statusCode()).isEqualTo(413);
  }

  @Test
  void refusesFileUploads() throws Exception {
    HttpResponse<String> response = send("POST", "multipart/form-data", "", false);

    assertThat(response.statusCode()).isEqualTo(415);
  }

  private HttpResponse<String> send(String method, String contentType, String body, boolean chunked)
      throws IOException, InterruptedException {
    BodyPublisher publisher =
        chunked
            ? BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(body.getBytes()))
            : BodyPublishers.ofString(body);
    try (HttpClient http = HttpClient.newHttpClient()) {
      return http.send(
          HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/sessions"))
              .header("Content-Type", contentType)
              .method(method, publisher)
              .build(),
          BodyHandlers.ofString());
    }
  }
}
