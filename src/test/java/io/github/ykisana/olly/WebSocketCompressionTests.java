package io.github.ykisana.olly;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Scanner;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class WebSocketCompressionTests {
  @Value("${local.server.port}")
  int port;

  @ParameterizedTest
  @ValueSource(strings = {"/graphql", "/ws/rooms/018f0000-0000-7000-8000-000000000000"})
  void acceptsSocketsWithoutTheCompressionThatBrowsersAskFor(String path) throws Exception {
    // Java's own client doesn't let a caller ask for extensions.
    try (Socket socket = new Socket("localhost", port)) {
      socket.setSoTimeout(10_000);
      socket
          .getOutputStream()
          .write(
              """
              GET %s HTTP/1.1
              Host: localhost
              Connection: Upgrade
              Upgrade: websocket
              Sec-WebSocket-Version: 13
              Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==
              Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits

              """
                  .formatted(path)
                  .replace("\n", "\r\n")
                  .getBytes(StandardCharsets.US_ASCII));

      String response = new Scanner(socket.getInputStream()).useDelimiter("\r\n\r\n").next();

      assertThat(response)
          .startsWith("HTTP/1.1 101")
          .doesNotContainIgnoringCase("Sec-WebSocket-Extensions");
    }
  }
}
