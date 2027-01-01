package io.github.ykisana.olly.room.ws;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.UncompressedUpgradeStrategy;
import java.util.List;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistration;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;
import org.springframework.web.socket.server.support.DefaultHandshakeHandler;

@ConditionalOnRole(Role.GATEWAY)
@Configuration(proxyBeanMethods = false)
@EnableWebSocket
class RoomWebSocketConfiguration implements WebSocketConfigurer {
  private final RoomWebSocketHandler handler;
  private final OllyProperties olly;

  RoomWebSocketConfiguration(RoomWebSocketHandler handler, OllyProperties olly) {
    this.handler = handler;
    this.olly = olly;
  }

  @Override
  public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
    WebSocketHandlerRegistration registration =
        registry
            .addHandler(handler, "/ws/rooms/{roomId}")
            .setHandshakeHandler(new DefaultHandshakeHandler(new UncompressedUpgradeStrategy()));
    List<String> origins = olly.auth().allowedOrigins();
    if (!origins.isEmpty()) {
      registration.setAllowedOrigins(origins.toArray(String[]::new));
    }
  }
}
