package io.github.ykisana.olly.identity;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "olly.auth.anonymous.enabled=false",
      "olly.auth.api-key.initial=" + InitialApiKeyTests.KEY
    })
class InitialApiKeyTests {
  static final String KEY = "olly_live_0123456789abcdef0123456789abcdef";

  @Value("${local.server.port}")
  int port;

  @Autowired InitialApiKey startup;

  @Test
  void letsAnOperatorInUntilTheKeyIsRevoked() {
    RestClient keys =
        RestClient.builder()
            .baseUrl("http://localhost:" + port + "/api/v1/api-keys")
            .defaultHeader("X-Api-Key", KEY)
            .defaultStatusHandler(status -> true, (request, response) -> {})
            .build();

    ResponseEntity<JsonNode> listed = keys.get().retrieve().toEntity(JsonNode.class);
    assertThat(listed.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode key = listed.getBody().at("/items/0");
    assertThat(key.at("/name").asString()).isEqualTo("initial");
    assertThat(key.at("/keyPrefix").asString()).isEqualTo("olly_live_01234567");

    keys.delete().uri("/{id}", key.at("/id").asString()).retrieve().toBodilessEntity();
    startup.run(new DefaultApplicationArguments());

    assertThat(keys.get().retrieve().toBodilessEntity().getStatusCode())
        .isEqualTo(HttpStatus.UNAUTHORIZED);
  }
}
