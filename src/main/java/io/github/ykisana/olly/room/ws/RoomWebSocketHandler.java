package io.github.ykisana.olly.room.ws;

import io.github.bucket4j.Bucket;
import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.OllyProperties.LimitSettings;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.RateLimit;
import io.github.ykisana.olly.identity.TenantContext;
import io.github.ykisana.olly.identity.TenantScope;
import io.github.ykisana.olly.identity.VerifiedWsTicket;
import io.github.ykisana.olly.identity.WsTicketService;
import io.github.ykisana.olly.realtime.drain.ConnectionDrain;
import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.github.ykisana.olly.room.AuthenticatedViewer;
import io.github.ykisana.olly.room.InvalidRoomTokenException;
import io.github.ykisana.olly.room.RoomInputException;
import io.github.ykisana.olly.room.RoomNotFoundException;
import io.github.ykisana.olly.room.RoomProjection;
import io.github.ykisana.olly.room.RoomService;
import io.github.ykisana.olly.room.RoomStateException;
import io.github.ykisana.olly.room.RoomViewSnapshot;
import io.github.ykisana.olly.room.Viewer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Raw WebSocket gateway for rooms at {@code /ws/rooms/{roomId}}. Clients authenticate with a first
 * {@code hello} frame rather than query parameters, receive viewer-specific snapshots over a
 * bounded per-connection send queue, and get a {@code reconnect} hint on queue overflow or server
 * shutdown.
 */
@ConditionalOnRole(Role.GATEWAY)
@Component
class RoomWebSocketHandler extends TextWebSocketHandler {
  private static final Logger logger = LoggerFactory.getLogger(RoomWebSocketHandler.class);

  static final int DEFAULT_QUEUE_CAPACITY = 32;
  static final Duration DEFAULT_PING_INTERVAL = Duration.ofSeconds(15);
  static final Duration DEFAULT_HELLO_TIMEOUT = Duration.ofSeconds(10);
  static final CloseStatus UNAUTHORIZED = new CloseStatus(4401, "Unauthorized");
  static final CloseStatus NOT_FOUND = new CloseStatus(4404, "Room not found");
  static final CloseStatus SLOW_CONSUMER =
      new CloseStatus(4408, "Slow consumer; reconnect with resume token");
  private static final String PREFIX = "/ws/rooms/";
  private static final OutboundFrame POISON = new OutboundFrame(null, null);

  private final RoomService rooms;
  private final RoomFeeds feeds;
  private final ConnectionDrain departures;
  private final WsTicketService wsTickets;
  private final boolean anonymousAllowed;
  private final JsonMapper json;
  private final int queueCapacity;
  private final Duration pingInterval;
  private final Duration helloTimeout;
  private final int messagesPerSecond;
  private final Map<String, Connection> connections = new ConcurrentHashMap<>();
  private final Counter connected;
  private final Counter disconnectedSlowConsumer;
  private final Counter disconnectedShutdown;
  private final Counter disconnectedUnauthorized;
  private final Counter disconnectedNotFound;
  private final Counter disconnectedQueryToken;
  private final Counter disconnectedHelloTimeout;
  private final Counter disconnectedRateLimited;

  @org.springframework.beans.factory.annotation.Autowired
  RoomWebSocketHandler(
      RoomService rooms,
      PubSub pubSub,
      ConnectionDrain departures,
      WsTicketService wsTickets,
      OllyProperties olly,
      JsonMapper json,
      MeterRegistry meters) {
    this(
        rooms,
        pubSub,
        departures,
        wsTickets,
        olly.auth().anonymous().enabled(),
        json,
        meters,
        DEFAULT_QUEUE_CAPACITY,
        DEFAULT_PING_INTERVAL,
        DEFAULT_HELLO_TIMEOUT,
        olly.limits().perParticipant());
  }

  RoomWebSocketHandler(
      RoomService rooms,
      PubSub pubSub,
      ConnectionDrain departures,
      JsonMapper json,
      MeterRegistry meters) {
    this(
        rooms,
        pubSub,
        departures,
        json,
        meters,
        DEFAULT_QUEUE_CAPACITY,
        DEFAULT_PING_INTERVAL,
        DEFAULT_HELLO_TIMEOUT);
  }

  RoomWebSocketHandler(
      RoomService rooms,
      PubSub pubSub,
      ConnectionDrain departures,
      JsonMapper json,
      MeterRegistry meters,
      int queueCapacity,
      Duration pingInterval,
      Duration helloTimeout) {
    this(
        rooms,
        pubSub,
        departures,
        null,
        true,
        json,
        meters,
        queueCapacity,
        pingInterval,
        helloTimeout,
        LimitSettings.defaults().perParticipant());
  }

  private RoomWebSocketHandler(
      RoomService rooms,
      PubSub pubSub,
      ConnectionDrain departures,
      WsTicketService wsTickets,
      boolean anonymousAllowed,
      JsonMapper json,
      MeterRegistry meters,
      int queueCapacity,
      Duration pingInterval,
      Duration helloTimeout,
      int messagesPerSecond) {
    this.rooms = rooms;
    this.feeds = new RoomFeeds(rooms, pubSub, json);
    this.departures = departures;
    this.wsTickets = wsTickets;
    this.anonymousAllowed = anonymousAllowed;
    this.json = json;
    this.queueCapacity = queueCapacity;
    this.pingInterval = pingInterval;
    this.helloTimeout = helloTimeout;
    this.messagesPerSecond = messagesPerSecond;
    Gauge.builder("olly.rooms.ws.connections", connections, Map::size)
        .description("Open room WebSocket connections")
        .register(meters);
    this.connected =
        Counter.builder("olly.rooms.ws.connected")
            .description("Room WebSocket connections opened")
            .register(meters);
    this.disconnectedSlowConsumer = disconnectedCounter(meters, "slow_consumer");
    this.disconnectedShutdown = disconnectedCounter(meters, "server_shutdown");
    this.disconnectedUnauthorized = disconnectedCounter(meters, "unauthorized");
    this.disconnectedNotFound = disconnectedCounter(meters, "not_found");
    this.disconnectedQueryToken = disconnectedCounter(meters, "query_token");
    this.disconnectedHelloTimeout = disconnectedCounter(meters, "hello_timeout");
    this.disconnectedRateLimited = disconnectedCounter(meters, "rate_limited");
  }

  private static Counter disconnectedCounter(MeterRegistry meters, String reason) {
    return Counter.builder("olly.rooms.ws.disconnected")
        .description("Room WebSocket connections closed by the gateway")
        .tag("reason", reason)
        .register(meters);
  }

  @Override
  public void afterConnectionEstablished(WebSocketSession session) throws Exception {
    URI uri = session.getUri();
    if (uri != null
        && uri.getRawQuery() != null
        && (uri.getRawQuery().contains("token") || uri.getRawQuery().contains("ticket"))) {
      disconnectedQueryToken.increment();
      session.close(
          CloseStatus.POLICY_VIOLATION.withReason(
              "Send the room token or WebSocket ticket in the hello frame, not the query string."));
      return;
    }
    UUID roomId = extractRoomId(uri);
    if (roomId == null) {
      session.close(CloseStatus.POLICY_VIOLATION.withReason("Invalid room id."));
      return;
    }
    Connection connection = new Connection(session, roomId);
    connections.put(session.getId(), connection);
    connected.increment();
    connection.start();
  }

  @Override
  protected void handleTextMessage(WebSocketSession session, TextMessage message) {
    Connection connection = connections.get(session.getId());
    if (connection == null || connection.isClosed()) {
      return;
    }
    if (!connection.messages.tryConsume(1)) {
      disconnectedRateLimited.increment();
      connection.closeWithFrame(
          errorFrame(null, "RATE_LIMITED", "Messages are coming too fast."),
          CloseStatus.POLICY_VIOLATION);
      return;
    }
    JsonNode frame;
    try {
      frame = json.readTree(message.getPayload());
    } catch (RuntimeException e) {
      connection.enqueue(errorFrame(null, "BAD_REQUEST", "Message must be valid JSON."));
      return;
    }
    if (!frame.isObject() || !frame.hasNonNull("type") || !frame.get("type").isString()) {
      connection.enqueue(errorFrame(null, "BAD_REQUEST", "Message must have a string type."));
      return;
    }
    String type = frame.get("type").stringValue();

    if (!connection.isAuthenticated()) {
      if (!"hello".equals(type)) {
        disconnectedUnauthorized.increment();
        connection.closeWithFrame(
            errorFrame(null, "UNAUTHORIZED", "First message must be hello."), UNAUTHORIZED);
        return;
      }
      if (!connection.closeIfHelloOverdue()
          && connection.helloReceivedOrOverdue.compareAndSet(false, true)) {
        handleHello(connection, frame);
      }
      return;
    }

    switch (type) {
      case "ping" -> connection.enqueue(pongFrame());
      case "input" -> connection.unlessLeaving(() -> handleInput(connection, frame));
      default ->
          connection.enqueue(
              errorFrame(null, "BAD_REQUEST", "Unknown message type '" + type + "'."));
    }
  }

  @Override
  public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
    Connection connection = connections.remove(session.getId());
    if (connection != null) {
      connection.cleanup();
    }
  }

  @Override
  public void handleTransportError(WebSocketSession session, Throwable exception) {
    Connection connection = connections.remove(session.getId());
    if (connection != null) {
      connection.cleanup();
    }
    logger.debug("WebSocket transport error for session {}", session.getId(), exception);
  }

  int activeConnections() {
    return connections.size();
  }

  private void handleHello(Connection connection, JsonNode frame) {
    String ticket = readString(frame, "ticket");
    String frameToken = readString(frame, "token");

    UUID tenantId;
    String effectiveToken;
    if (ticket != null) {
      if (wsTickets == null) {
        disconnectedUnauthorized.increment();
        connection.closeWithFrame(
            errorFrame(null, "UNAUTHORIZED", "Invalid or expired WebSocket ticket."), UNAUTHORIZED);
        return;
      }
      Optional<VerifiedWsTicket> verified = wsTickets.consume(ticket, connection.roomId);
      if (verified.isEmpty()) {
        disconnectedUnauthorized.increment();
        connection.closeWithFrame(
            errorFrame(null, "UNAUTHORIZED", "Invalid or expired WebSocket ticket."), UNAUTHORIZED);
        return;
      }
      tenantId = verified.get().tenantId();
      effectiveToken = verified.get().roomToken() != null ? verified.get().roomToken() : frameToken;
    } else {
      if (!anonymousAllowed) {
        disconnectedUnauthorized.increment();
        connection.closeWithFrame(
            errorFrame(
                null,
                "UNAUTHORIZED",
                "WebSocket ticket is required when anonymous access is disabled."),
            UNAUTHORIZED);
        return;
      }
      tenantId = TenantContext.DEFAULT_TENANT_ID;
      effectiveToken = frameToken;
    }

    if (effectiveToken == null) {
      disconnectedUnauthorized.increment();
      connection.closeWithFrame(
          errorFrame(null, "UNAUTHORIZED", "Room token must not be blank."), UNAUTHORIZED);
      return;
    }

    AuthenticatedViewer authenticated;
    try (TenantScope.Handle _ = TenantScope.bind(tenantId)) {
      authenticated = rooms.authenticate(connection.roomId, effectiveToken);
    } catch (RoomNotFoundException e) {
      disconnectedNotFound.increment();
      connection.closeWithFrame(errorFrame(null, "NOT_FOUND", e.getMessage()), NOT_FOUND);
      return;
    } catch (InvalidRoomTokenException e) {
      disconnectedUnauthorized.increment();
      connection.closeWithFrame(errorFrame(null, "UNAUTHORIZED", e.getMessage()), UNAUTHORIZED);
      return;
    }

    connection.authenticate(authenticated, effectiveToken, tenantId);
    connection.enqueue(welcomeFrame(connection.roomId, authenticated.viewer()));
    // Follow the room before reading its first view, so updates in between aren't missed.
    connection.subscribe(feeds.follow(connection.roomId, connection::showIfNewer));
    rooms.project(connection.roomId).ifPresent(connection::showIfNewer);
  }

  private static String readString(JsonNode frame, String field) {
    JsonNode node = frame.get(field);
    if (node == null || !node.isString() || node.stringValue().isBlank()) {
      return null;
    }
    return node.stringValue().strip();
  }

  private void handleInput(Connection connection, JsonNode frame) {
    UUID inputId;
    try {
      JsonNode idNode = frame.get("inputId");
      if (idNode == null || !idNode.isString()) {
        connection.enqueue(errorFrame(null, "BAD_REQUEST", "inputId must be a UUID."));
        return;
      }
      inputId = UUID.fromString(idNode.stringValue());
    } catch (IllegalArgumentException e) {
      connection.enqueue(errorFrame(null, "BAD_REQUEST", "inputId must be a valid UUID."));
      return;
    }

    JsonNode kindNode = frame.get("kind");
    if (kindNode == null || !kindNode.isString() || kindNode.stringValue().isBlank()) {
      connection.enqueue(errorFrame(inputId, "BAD_REQUEST", "kind must not be blank."));
      return;
    }
    String kind = kindNode.stringValue().strip();
    JsonNode payload = frame.get("payload");

    try (TenantScope.Handle _ = TenantScope.bind(connection.tenantId)) {
      RoomViewSnapshot updated =
          rooms.submitInput(connection.roomId, connection.token, inputId, kind, payload);
      connection.enqueue(ackFrame(inputId, updated.version()));
      connection.showIfNewer(updated.version(), () -> updated);
    } catch (RoomInputException | IllegalArgumentException e) {
      connection.enqueue(errorFrame(inputId, "BAD_REQUEST", e.getMessage()));
    } catch (RoomStateException e) {
      connection.enqueue(errorFrame(inputId, "CONFLICT", e.getMessage()));
    } catch (DependencyUnavailableException e) {
      connection.enqueue(
          errorFrame(inputId, "UNAVAILABLE", "The room can't be reached right now. Try again."));
    } catch (InvalidRoomTokenException e) {
      connection.closeWithFrame(errorFrame(inputId, "UNAUTHORIZED", e.getMessage()), UNAUTHORIZED);
    } catch (RoomNotFoundException e) {
      connection.closeWithFrame(errorFrame(inputId, "NOT_FOUND", e.getMessage()), NOT_FOUND);
    }
  }

  private String welcomeFrame(UUID roomId, Viewer viewer) {
    ObjectNode node = json.createObjectNode();
    node.put("type", "welcome");
    node.put("roomId", roomId.toString());
    switch (viewer) {
      case Viewer.Host _ -> node.put("role", "HOST");
      case Viewer.Player player -> {
        node.put("role", "PLAYER");
        node.put("participantId", player.participantId().toString());
      }
    }
    return json.writeValueAsString(node);
  }

  private String viewFrame(RoomViewSnapshot snapshot) {
    ObjectNode node = json.createObjectNode();
    node.put("type", "view");
    node.put("roomId", snapshot.roomId().toString());
    node.put("version", snapshot.version());
    if (snapshot.nextDeadline() != null) {
      node.put("nextDeadline", snapshot.nextDeadline().toString());
    } else {
      node.putNull("nextDeadline");
    }
    node.set("view", snapshot.view());
    return json.writeValueAsString(node);
  }

  private String ackFrame(UUID inputId, long version) {
    ObjectNode node = json.createObjectNode();
    node.put("type", "ack");
    node.put("inputId", inputId.toString());
    node.put("version", version);
    return json.writeValueAsString(node);
  }

  private String pongFrame() {
    return "{\"type\":\"pong\"}";
  }

  private String reconnectFrame(String reason) {
    ObjectNode node = json.createObjectNode();
    node.put("type", "reconnect");
    node.put("reason", reason);
    return json.writeValueAsString(node);
  }

  private String errorFrame(UUID inputId, String code, String message) {
    ObjectNode node = json.createObjectNode();
    node.put("type", "error");
    if (inputId != null) {
      node.put("inputId", inputId.toString());
    }
    node.put("code", code);
    node.put("message", message);
    return json.writeValueAsString(node);
  }

  private static UUID extractRoomId(URI uri) {
    if (uri == null || uri.getPath() == null) {
      return null;
    }
    String path = uri.getPath();
    int index = path.indexOf(PREFIX);
    if (index < 0) {
      return null;
    }
    String rest = path.substring(index + PREFIX.length());
    if (rest.isEmpty() || rest.contains("/")) {
      return null;
    }
    try {
      return UUID.fromString(rest);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private record OutboundFrame(String text, CloseStatus closeAfter) {}

  private final class Connection {
    private final WebSocketSession session;
    private final UUID roomId;
    private final BlockingQueue<OutboundFrame> outbound = new LinkedBlockingQueue<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final CompletableFuture<Void> gone = new CompletableFuture<>();

    /** Held while an input is handled, so that its answer comes before a goodbye. */
    private final Object inputUnderWay = new Object();

    private final AtomicBoolean helloReceivedOrOverdue = new AtomicBoolean(false);
    private final long helloDeadline = System.nanoTime() + helloTimeout.toNanos();
    private final Bucket messages = RateLimit.bucket(messagesPerSecond);
    private volatile Viewer viewer;
    private volatile String token;
    private volatile UUID tenantId;
    private volatile PubSub.Subscription subscription;
    private volatile Thread drainThread;
    private long shownVersion;

    Connection(WebSocketSession session, UUID roomId) {
      this.session = session;
      this.roomId = roomId;
    }

    void start() {
      departures.register(this::leave, gone);
      drainThread = Thread.ofVirtual().name("room-ws-" + session.getId()).start(this::drainLoop);
    }

    synchronized void authenticate(AuthenticatedViewer authenticated, String token, UUID tenantId) {
      this.token = token;
      this.tenantId = tenantId;
      // The feed may still bring versions from before this viewer came.
      this.shownVersion = authenticated.version() - 1;
      this.viewer = authenticated.viewer();
    }

    void subscribe(PubSub.Subscription subscription) {
      this.subscription = subscription;
      if (closed.get()) {
        subscription.close();
      }
    }

    boolean isAuthenticated() {
      return viewer != null;
    }

    boolean isClosed() {
      return closed.get();
    }

    void showIfNewer(RoomProjection room) {
      showIfNewer(room.version(), () -> room.viewFor(viewer));
    }

    /** Checks the version and queues its view in one go, so an older one can't come later. */
    synchronized void showIfNewer(long version, Supplier<RoomViewSnapshot> view) {
      if (version > shownVersion && !isClosed()) {
        enqueue(viewFrame(view.get()));
        shownVersion = version;
      }
    }

    void enqueue(String text) {
      if (closed.get()) {
        return;
      }
      if (outbound.size() >= queueCapacity) {
        disconnectedSlowConsumer.increment();
        closeWithFrame(reconnectFrame("slow_consumer"), SLOW_CONSUMER);
        return;
      }
      outbound.add(new OutboundFrame(text, null));
    }

    void unlessLeaving(Runnable handleInput) {
      synchronized (inputUnderWay) {
        if (!isClosed()) {
          handleInput.run();
        }
      }
    }

    /** Closes the connection once everything that's queued is sent. */
    private void leave() {
      synchronized (inputUnderWay) {
        if (closed.compareAndSet(false, true)) {
          disconnectedShutdown.increment();
          closeSubscription();
          outbound.add(
              new OutboundFrame(reconnectFrame("server_shutdown"), CloseStatus.GOING_AWAY));
        }
      }
    }

    void closeWithFrame(String text, CloseStatus status) {
      if (!closed.compareAndSet(false, true)) {
        return;
      }
      closeSubscription();
      outbound.clear();
      outbound.add(new OutboundFrame(text, status));
    }

    void cleanup() {
      closed.set(true);
      closeSubscription();
      outbound.clear();
      outbound.add(POISON);
      Thread thread = drainThread;
      if (thread != null && thread != Thread.currentThread()) {
        thread.interrupt();
      }
    }

    private void closeSubscription() {
      PubSub.Subscription sub = subscription;
      subscription = null;
      if (sub != null) {
        sub.close();
      }
    }

    private void drainLoop() {
      try {
        while (true) {
          OutboundFrame frame = outbound.poll(nextWakeUp(), TimeUnit.NANOSECONDS);
          if (frame == null) {
            if (!closeIfHelloOverdue()) {
              session.sendMessage(new PingMessage());
            }
            continue;
          }
          if (frame == POISON) {
            break;
          }
          if (frame.text() != null && session.isOpen()) {
            session.sendMessage(new TextMessage(frame.text()));
          }
          if (frame.closeAfter() != null) {
            closeSessionQuietly(frame.closeAfter());
            break;
          }
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } catch (IOException | RuntimeException e) {
        logger.debug("Closing room WebSocket {} after write failure", session.getId(), e);
        closeSessionQuietly(CloseStatus.SERVER_ERROR);
      } finally {
        closed.set(true); // Before the subscription goes, in case it's only being made now.
        connections.remove(session.getId());
        closeSubscription();
        gone.complete(null);
      }
    }

    private long nextWakeUp() {
      long ping = pingInterval.toNanos();
      return helloReceivedOrOverdue.get()
          ? ping
          : Math.min(ping, Math.max(0, helloDeadline - System.nanoTime()));
    }

    /** Returns whether it closed the connection. */
    boolean closeIfHelloOverdue() {
      if (System.nanoTime() - helloDeadline < 0
          || !helloReceivedOrOverdue.compareAndSet(false, true)) {
        return false;
      }
      disconnectedHelloTimeout.increment();
      closeWithFrame(errorFrame(null, "UNAUTHORIZED", "No hello came in time."), UNAUTHORIZED);
      return true;
    }

    private void closeSessionQuietly(CloseStatus status) {
      try {
        if (session.isOpen()) {
          session.close(status);
        }
      } catch (IOException | RuntimeException ignored) {
        // Connection already closed.
      }
    }
  }
}
