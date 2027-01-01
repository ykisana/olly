package io.github.ykisana.olly.room;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.ykisana.olly.OllyApplication;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.Banner;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

class RoomShutdownTests {
  private static final ParameterizedTypeReference<Map<String, Object>> JSON =
      new ParameterizedTypeReference<>() {};

  @Test
  void opensARoomForARequestThatComesJustBeforeTheWebServerStops() {
    LastCaller caller = new LastCaller();
    try (ConfigurableApplicationContext app =
        new SpringApplicationBuilder(OllyApplication.class)
            .bannerMode(Banner.Mode.OFF)
            .registerShutdownHook(false)
            .initializers(
                context -> context.getBeanFactory().registerSingleton("lastCaller", caller))
            .run(
                "--server.port=0",
                "--server.address=127.0.0.1",
                "--spring.datasource.url=jdbc:h2:mem:room-shutdown")) {
      int port = ((WebServerApplicationContext) app).getWebServer().getPort();
      caller.http = RestClient.create("http://127.0.0.1:" + port);
      caller.sessionId =
          (String)
              caller
                  .http
                  .post()
                  .uri("/api/v1/sessions")
                  .contentType(MediaType.APPLICATION_JSON)
                  .body(Map.of("kind", "prompt"))
                  .retrieve()
                  .body(JSON)
                  .get("id");
    }

    assertThat(caller.opened).containsKey("hostToken");
  }

  /** Opens a room once most components have stopped, right before the web server does. */
  private static final class LastCaller implements SmartLifecycle {
    private RestClient http;
    private String sessionId;
    private Map<String, Object> opened;
    private boolean running;

    @Override
    public void start() {
      running = true;
    }

    @Override
    public void stop() {
      running = false;
      opened =
          http.post()
              .uri("/api/v1/sessions/{id}/room", sessionId)
              .retrieve()
              .onStatus(_ -> true, (_, _) -> {})
              .body(JSON);
    }

    @Override
    public boolean isRunning() {
      return running;
    }

    @Override
    public int getPhase() {
      return DEFAULT_PHASE - 1;
    }
  }
}
