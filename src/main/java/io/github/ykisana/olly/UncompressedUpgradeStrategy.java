package io.github.ykisana.olly;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import java.security.Principal;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.web.socket.WebSocketExtension;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.server.standard.StandardWebSocketUpgradeStrategy;

/**
 * Accepts WebSockets without compression, which takes about 300 KB of memory for each socket and
 * saves little on small messages. Browsers ask for it, and Tomcat has no setting to refuse it, so
 * this hides the request from Tomcat.
 */
public class UncompressedUpgradeStrategy extends StandardWebSocketUpgradeStrategy {
  @Override
  public void upgrade(
      ServerHttpRequest request,
      ServerHttpResponse response,
      String protocol,
      List<WebSocketExtension> extensions,
      Principal user,
      WebSocketHandler handler,
      Map<String, Object> attributes) {
    super.upgrade(
        new ServletServerHttpRequest(new WithoutExtensions(getHttpServletRequest(request))),
        response,
        protocol,
        List.of(),
        user,
        handler,
        attributes);
  }

  private static final class WithoutExtensions extends HttpServletRequestWrapper {
    WithoutExtensions(HttpServletRequest request) {
      super(request);
    }

    @Override
    public Enumeration<String> getHeaders(String name) {
      return name.equalsIgnoreCase(WebSocketHttpHeaders.SEC_WEBSOCKET_EXTENSIONS)
          ? Collections.emptyEnumeration()
          : super.getHeaders(name);
    }
  }
}
