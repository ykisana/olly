package io.github.ykisana.olly.realtime;

import io.github.ykisana.olly.UncompressedUpgradeStrategy;
import io.github.ykisana.olly.realtime.drain.ConnectionDrain;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.springframework.boot.graphql.autoconfigure.GraphQlProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.graphql.server.webmvc.GraphQlWebSocketHandler;
import org.springframework.web.servlet.HandlerMapping;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.WebSocketHandlerDecorator;
import org.springframework.web.socket.server.HandshakeHandler;
import org.springframework.web.socket.server.support.DefaultHandshakeHandler;
import org.springframework.web.socket.server.support.WebSocketHandlerMapping;

@Configuration(proxyBeanMethods = false)
class GraphQlSocketConfiguration {
  @Bean
  DefaultHandshakeHandler graphQlHandshakes() {
    return new DefaultHandshakeHandler(new UncompressedUpgradeStrategy());
  }

  /**
   * Takes the place of Spring Boot's mapping, which leaves sockets open until their subscriptions
   * have ended. Clients don't subscribe again after that, but do after a restart.
   */
  @Bean
  HandlerMapping graphQlSockets(
      GraphQlWebSocketHandler handler,
      GraphQlProperties graphQl,
      DefaultHandshakeHandler graphQlHandshakes,
      ConnectionDrain drain) {
    HandshakeHandler handshakes =
        (request, response, socketHandler, attributes) ->
            graphQlHandshakes.doHandshake(
                request, response, new DrainedHandler(socketHandler, drain), attributes);
    WebSocketHandlerMapping mapping = new WebSocketHandlerMapping();
    mapping.setWebSocketUpgradeMatch(true);
    mapping.setUrlMap(
        Map.of(graphQl.getHttp().getPath(), handler.initWebSocketHttpRequestHandler(handshakes)));
    mapping.setOrder(-2); // Ahead of the mapping for HTTP requests on the same path.
    return mapping;
  }

  /** Handles one socket. */
  private static final class DrainedHandler extends WebSocketHandlerDecorator {
    private final ConnectionDrain drain;
    private final CompletableFuture<Void> gone = new CompletableFuture<>();

    DrainedHandler(WebSocketHandler delegate, ConnectionDrain drain) {
      super(delegate);
      this.drain = drain;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
      super.afterConnectionEstablished(session);
      drain.register(() -> restart(session), gone);
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status)
        throws Exception {
      try {
        super.afterConnectionClosed(session, status);
      } finally {
        gone.complete(null);
      }
    }

    private static void restart(WebSocketSession session) {
      try {
        session.close(CloseStatus.SERVICE_RESTARTED);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }
}
