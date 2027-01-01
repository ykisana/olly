package io.github.ykisana.olly.room.ws;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.ykisana.olly.realtime.drain.ConnectionDrain;
import io.github.ykisana.olly.realtime.drain.TestConnectionDrain;
import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.github.ykisana.olly.room.AuthenticatedViewer;
import io.github.ykisana.olly.room.RoomProjection;
import io.github.ykisana.olly.room.RoomService;
import io.github.ykisana.olly.room.RoomUpdate;
import io.github.ykisana.olly.room.RoomViewSnapshot;
import io.github.ykisana.olly.room.Viewer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.security.Principal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketExtension;
import org.springframework.web.socket.WebSocketMessage;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.JsonNodeFactory;

class RoomWebSocketBackpressureTests {
  private static final Duration HELLO_TIMEOUT = Duration.ofSeconds(10);
  private static final TextMessage HELLO =
      new TextMessage("{\"type\":\"hello\",\"token\":\"host-tok\"}");

  private final JsonMapper json = JsonMapper.builder().build();
  private final ConnectionDrain drain = TestConnectionDrain.immediate();

  @Test
  void disconnectsSlowConsumerWithReconnectHintWhenQueueOverflows() throws Exception {
    UUID roomId = UUID.randomUUID();
    RoomService rooms = mock(RoomService.class);
    when(rooms.authenticate(roomId, "host-tok"))
        .thenReturn(new AuthenticatedViewer(Viewer.host(), 1));
    when(rooms.project(roomId)).thenReturn(version(roomId, 1));

    PubSub noopPubSub =
        new PubSub() {
          @Override
          public void publish(String channel, byte[] payload) {}

          @Override
          public Subscription subscribe(String channel, Consumer<byte[]> listener) {
            return () -> {};
          }
        };

    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    RoomWebSocketHandler handler =
        new RoomWebSocketHandler(
            rooms, noopPubSub, drain, json, meters, 2, Duration.ofMinutes(1), HELLO_TIMEOUT);

    CountDownLatch releaseFirstSend = new CountDownLatch(1);
    CountDownLatch firstSendStarted = new CountDownLatch(1);
    RecordingSession session =
        new RecordingSession("s1", roomId, firstSendStarted, releaseFirstSend);

    handler.afterConnectionEstablished(session);
    assertThat(meters.get("olly.rooms.ws.connections").gauge().value()).isEqualTo(1.0);
    handler.handleTextMessage(
        session, new TextMessage("{\"type\":\"hello\",\"token\":\"host-tok\"}"));
    assertThat(firstSendStarted.await(5, TimeUnit.SECONDS)).isTrue();

    // Queue capacity is 2; flood ping replies while drain thread is blocked on first send.
    for (int i = 0; i < 6; i++) {
      handler.handleTextMessage(session, new TextMessage("{\"type\":\"ping\"}"));
    }
    releaseFirstSend.countDown();

    await()
        .untilAsserted(() ->
            assertThat(session.closeStatus.get()).isEqualTo(RoomWebSocketHandler.SLOW_CONSUMER));
    assertThat(session.sent)
        .anySatisfy(frame ->
            assertThat(frame)
                .contains("\"type\":\"reconnect\"")
                .contains("\"reason\":\"slow_consumer\""));
    assertThat(
            meters
                .get("olly.rooms.ws.disconnected")
                .tag("reason", "slow_consumer")
                .counter()
                .count())
        .isEqualTo(1.0);
    await()
        .untilAsserted(() ->
            assertThat(meters.get("olly.rooms.ws.connections").gauge().value()).isEqualTo(0.0));
    assertThat(meters.get("olly.rooms.ws.connected").counter().count()).isEqualTo(1);
  }

  @Test
  void sendsServerShutdownReconnectHintOnStop() throws Exception {
    UUID roomId = UUID.randomUUID();
    RoomService rooms = mock(RoomService.class);
    when(rooms.authenticate(roomId, "host-tok"))
        .thenReturn(new AuthenticatedViewer(Viewer.host(), 1));
    when(rooms.project(roomId)).thenReturn(version(roomId, 1));

    PubSub noopPubSub =
        new PubSub() {
          @Override
          public void publish(String channel, byte[] payload) {}

          @Override
          public Subscription subscribe(String channel, Consumer<byte[]> listener) {
            return () -> {};
          }
        };

    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    RoomWebSocketHandler handler = new RoomWebSocketHandler(rooms, noopPubSub, drain, json, meters);
    RecordingSession session = new RecordingSession("s2", roomId, null, null);
    handler.afterConnectionEstablished(session);
    handler.handleTextMessage(
        session, new TextMessage("{\"type\":\"hello\",\"token\":\"host-tok\"}"));
    await().untilAsserted(() -> assertThat(session.sent).hasSize(2));

    drain.stop();

    await()
        .untilAsserted(
            () -> assertThat(session.closeStatus.get()).isEqualTo(CloseStatus.GOING_AWAY));
    assertThat(session.sent.getLast())
        .contains("\"type\":\"reconnect\"")
        .contains("\"reason\":\"server_shutdown\"");
    assertThat(
            meters
                .get("olly.rooms.ws.disconnected")
                .tag("reason", "server_shutdown")
                .counter()
                .count())
        .isEqualTo(1.0);
  }

  @Test
  void answersAnInputUnderWayAndSendsWhatIsQueuedBeforeTheHint() throws Exception {
    UUID roomId = UUID.randomUUID();
    UUID inputId = UUID.randomUUID();
    CountDownLatch handling = new CountDownLatch(1);
    CountDownLatch handled = new CountDownLatch(1);
    RoomService rooms = roomWithHost(roomId);
    when(rooms.submitInput(roomId, "host-tok", inputId, "start", null))
        .thenAnswer(_ -> {
          handling.countDown();
          handled.await();
          return new RoomViewSnapshot(roomId, 2, null, JsonNodeFactory.instance.objectNode());
        });
    CountDownLatch sending = new CountDownLatch(1);
    CountDownLatch sent = new CountDownLatch(1);
    // The answer and the new view fill the queue behind the welcome, which is still being sent.
    RoomWebSocketHandler handler =
        new RoomWebSocketHandler(
            rooms,
            silentPubSub(),
            drain,
            json,
            new SimpleMeterRegistry(),
            2,
            Duration.ofMinutes(1),
            HELLO_TIMEOUT);
    RecordingSession session = new RecordingSession("s11", roomId, sending, sent);
    handler.afterConnectionEstablished(session);
    handler.handleTextMessage(session, HELLO);
    sending.await();
    Thread input =
        Thread.startVirtualThread(() -> handler.handleTextMessage(session, input(inputId)));
    handling.await();
    AtomicBoolean stopped = new AtomicBoolean();

    drain.stop(() -> stopped.set(true));
    handled.countDown();
    input.join();
    assertThat(stopped).isFalse();
    sent.countDown();

    await().untilTrue(stopped);
    assertThat(session.sent)
        .extracting(frame -> json.readTree(frame).get("type").stringValue())
        .containsExactly("welcome", "ack", "view", "reconnect");
  }

  @Test
  void handlesNoInputFromAPlayerWhoWasSentAway() throws Exception {
    UUID roomId = UUID.randomUUID();
    RoomService rooms = roomWithHost(roomId);
    AtomicBoolean submitted = new AtomicBoolean();
    when(rooms.submitInput(any(), any(), any(), any(), any()))
        .thenAnswer(_ -> {
          submitted.set(true);
          return new RoomViewSnapshot(roomId, 2, null, JsonNodeFactory.instance.objectNode());
        });
    CountDownLatch sending = new CountDownLatch(1);
    CountDownLatch sent = new CountDownLatch(1);
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    RoomWebSocketHandler handler =
        new RoomWebSocketHandler(rooms, silentPubSub(), drain, json, meters);
    RecordingSession session = new RecordingSession("s12", roomId, sending, sent);
    handler.afterConnectionEstablished(session);
    handler.handleTextMessage(session, HELLO);
    sending.await();

    drain.stop();
    await()
        .until(() ->
            meters
                    .get("olly.rooms.ws.disconnected")
                    .tag("reason", "server_shutdown")
                    .counter()
                    .count()
                == 1);
    handler.handleTextMessage(session, input(UUID.randomUUID()));
    sent.countDown();

    assertThat(submitted).isFalse();
  }

  @Test
  void forgetsAnIdleViewerWhoseConnectionIsGone() throws Exception {
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    RoomWebSocketHandler handler =
        new RoomWebSocketHandler(
            mock(RoomService.class),
            mock(PubSub.class),
            drain,
            json,
            meters,
            2,
            Duration.ofMillis(50),
            HELLO_TIMEOUT);
    RecordingSession session = new RecordingSession("s3", UUID.randomUUID(), null, null);
    handler.afterConnectionEstablished(session);
    await().untilAsserted(() -> assertThat(session.pings.get()).isGreaterThan(1));
    assertThat(meters.get("olly.rooms.ws.connections").gauge().value()).isEqualTo(1);

    session.lost.set(true);

    await()
        .untilAsserted(
            () -> assertThat(meters.get("olly.rooms.ws.connections").gauge().value()).isZero());
  }

  @Test
  void closesOnlySocketsThatDontSayHelloInTime() throws Exception {
    UUID roomId = UUID.randomUUID();
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    RoomWebSocketHandler handler =
        new RoomWebSocketHandler(
            roomWithHost(roomId),
            silentPubSub(),
            drain,
            json,
            meters,
            4,
            Duration.ofMillis(50),
            Duration.ofMillis(300));
    RecordingSession silent = new RecordingSession("s4", roomId, null, null);
    RecordingSession polite = new RecordingSession("s5", roomId, null, null);
    try {
      handler.afterConnectionEstablished(silent);
      handler.afterConnectionEstablished(polite);
      handler.handleTextMessage(polite, HELLO);

      await()
          .untilAsserted(() ->
              assertThat(silent.closeStatus.get()).isEqualTo(RoomWebSocketHandler.UNAUTHORIZED));
      assertThat(silent.sent).singleElement().asString().contains("UNAUTHORIZED");
      assertThat(
              meters
                  .get("olly.rooms.ws.disconnected")
                  .tag("reason", "hello_timeout")
                  .counter()
                  .count())
          .isEqualTo(1);
      int pings = polite.pings.get();
      await().untilAsserted(() -> assertThat(polite.pings.get()).isGreaterThan(pings + 6));
      assertThat(polite.isOpen()).isTrue();
    } finally {
      drain.stop();
    }
  }

  @Test
  void refusesALateHelloWhileAnotherMessageIsStillBeingSent() throws Exception {
    UUID roomId = UUID.randomUUID();
    Duration helloTimeout = Duration.ofMillis(100);
    RoomWebSocketHandler handler =
        new RoomWebSocketHandler(
            roomWithHost(roomId),
            silentPubSub(),
            drain,
            json,
            new SimpleMeterRegistry(),
            4,
            Duration.ofMinutes(1),
            helloTimeout);
    CountDownLatch sending = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    RecordingSession session = new RecordingSession("s6", roomId, sending, release);

    handler.afterConnectionEstablished(session);
    handler.handleTextMessage(session, new TextMessage("not JSON"));
    assertThat(sending.await(5, TimeUnit.SECONDS)).isTrue();
    Thread.sleep(helloTimeout);
    handler.handleTextMessage(session, HELLO);
    release.countDown();

    await()
        .untilAsserted(() ->
            assertThat(session.closeStatus.get()).isEqualTo(RoomWebSocketHandler.UNAUTHORIZED));
    assertThat(session.sent).noneMatch(frame -> frame.contains("welcome"));
  }

  @Test
  void neverShowsAnOlderVersionAfterANewerOne() throws Exception {
    UUID roomId = UUID.randomUUID();
    CountDownLatch projecting = new CountDownLatch(1);
    CountDownLatch projected = new CountDownLatch(1);
    RoomService rooms = roomWithHost(roomId);
    when(rooms.project(roomId))
        .thenReturn(
            Optional.of(
                new RoomProjection(
                    roomId,
                    1,
                    null,
                    _ -> {
                      projecting.countDown();
                      awaitQuietly(projected);
                      return JsonNodeFactory.instance.objectNode();
                    })));
    UUID inputId = UUID.randomUUID();
    when(rooms.submitInput(roomId, "host-tok", inputId, "start", null))
        .thenReturn(new RoomViewSnapshot(roomId, 2, null, JsonNodeFactory.instance.objectNode()));
    RoomWebSocketHandler handler =
        new RoomWebSocketHandler(rooms, silentPubSub(), drain, json, new SimpleMeterRegistry());
    RecordingSession session = new RecordingSession("s7", roomId, null, null);
    handler.afterConnectionEstablished(session);
    try {
      Thread hello = Thread.startVirtualThread(() -> handler.handleTextMessage(session, HELLO));
      projecting.await();
      Thread input =
          Thread.startVirtualThread(() ->
              handler.handleTextMessage(
                  session,
                  new TextMessage(
                      "{\"type\":\"input\",\"kind\":\"start\",\"inputId\":\"" + inputId + "\"}")));
      await().untilAsserted(() -> assertThat(session.sent).anyMatch(f -> f.contains("ack")));
      projected.countDown();
      hello.join();
      input.join();

      await().untilAsserted(() -> assertThat(shownVersions(session)).containsExactly(1L, 2L));
    } finally {
      projected.countDown();
      drain.stop();
    }
  }

  @Test
  void showsAPlayerNothingFromBeforeTheyJoined() throws Exception {
    UUID roomId = UUID.randomUUID();
    RoomService rooms = roomWithHost(roomId);
    when(rooms.authenticate(roomId, "player-tok"))
        .thenReturn(new AuthenticatedViewer(Viewer.player(UUID.randomUUID()), 9));
    CountDownLatch readingOld = new CountDownLatch(1);
    CountDownLatch readOld = new CountDownLatch(1);
    CountDownLatch readingNew = new CountDownLatch(1);
    CountDownLatch readNew = new CountDownLatch(1);
    when(rooms.project(roomId))
        .thenReturn(version(roomId, 1))
        .thenAnswer(_ -> {
          readingOld.countDown();
          readOld.await();
          return version(roomId, 7);
        })
        .thenAnswer(_ -> {
          readingNew.countDown();
          readNew.await();
          return version(roomId, 9);
        });
    AtomicReference<Consumer<byte[]>> updates = new AtomicReference<>();
    PubSub pubSub = mock(PubSub.class);
    when(pubSub.subscribe(anyString(), any()))
        .thenAnswer(call -> {
          updates.set(call.getArgument(1));
          return (PubSub.Subscription) () -> {};
        });
    RoomWebSocketHandler handler =
        new RoomWebSocketHandler(rooms, pubSub, drain, json, new SimpleMeterRegistry());
    RecordingSession host = new RecordingSession("s8", roomId, null, null);
    RecordingSession player = new RecordingSession("s9", roomId, null, null);
    try {
      handler.afterConnectionEstablished(host);
      handler.handleTextMessage(host, HELLO);
      updates.get().accept(json.writeValueAsBytes(new RoomUpdate(roomId, 7, Instant.EPOCH)));
      readingOld.await();
      handler.afterConnectionEstablished(player);
      Thread.startVirtualThread(() ->
          handler.handleTextMessage(
              player, new TextMessage("{\"type\":\"hello\",\"token\":\"player-tok\"}")));
      readingNew.await();

      readOld.countDown();
      await().untilAsserted(() -> assertThat(shownVersions(host)).containsExactly(1L, 7L));
      readNew.countDown();

      await().untilAsserted(() -> assertThat(shownVersions(player)).endsWith(9L));
      assertThat(shownVersions(player)).containsExactly(9L);
    } finally {
      readOld.countDown();
      readNew.countDown();
      drain.stop();
    }
  }

  @Test
  void stopsFollowingForAViewerWhoLeavesDuringHello() throws Exception {
    UUID roomId = UUID.randomUUID();
    CountDownLatch subscribing = new CountDownLatch(1);
    CountDownLatch subscribed = new CountDownLatch(1);
    AtomicBoolean following = new AtomicBoolean();
    PubSub pubSub = mock(PubSub.class);
    when(pubSub.subscribe(anyString(), any()))
        .thenAnswer(_ -> {
          subscribing.countDown();
          subscribed.await();
          following.set(true);
          return (PubSub.Subscription) () -> following.set(false);
        });
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    RoomWebSocketHandler handler =
        new RoomWebSocketHandler(roomWithHost(roomId), pubSub, drain, json, meters);
    RecordingSession session = new RecordingSession("s10", roomId, null, null);
    session.lost.set(true);
    handler.afterConnectionEstablished(session);

    Thread hello = Thread.startVirtualThread(() -> handler.handleTextMessage(session, HELLO));
    subscribing.await();
    await()
        .untilAsserted(
            () -> assertThat(meters.get("olly.rooms.ws.connections").gauge().value()).isZero());
    subscribed.countDown();
    hello.join();

    assertThat(following).isFalse();
  }

  private static TextMessage input(UUID inputId) {
    return new TextMessage(
        "{\"type\":\"input\",\"kind\":\"start\",\"inputId\":\"" + inputId + "\"}");
  }

  private static Optional<RoomProjection> version(UUID roomId, long version) {
    return Optional.of(
        new RoomProjection(roomId, version, null, _ -> JsonNodeFactory.instance.objectNode()));
  }

  private List<Long> shownVersions(RecordingSession session) {
    return session.sent.stream()
        .map(json::readTree)
        .filter(frame -> frame.get("type").stringValue().equals("view"))
        .map(frame -> frame.get("version").longValue())
        .toList();
  }

  private static void awaitQuietly(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static RoomService roomWithHost(UUID roomId) {
    RoomService rooms = mock(RoomService.class);
    when(rooms.authenticate(roomId, "host-tok"))
        .thenReturn(new AuthenticatedViewer(Viewer.host(), 1));
    when(rooms.project(roomId)).thenReturn(Optional.empty());
    return rooms;
  }

  private static PubSub silentPubSub() {
    PubSub pubSub = mock(PubSub.class);
    when(pubSub.subscribe(anyString(), any())).thenReturn(() -> {});
    return pubSub;
  }

  private static final class RecordingSession implements WebSocketSession {
    private final String id;
    private final URI uri;
    private final CountDownLatch firstSendStarted;
    private final CountDownLatch releaseFirstSend;
    private final AtomicBoolean blockedOnce = new AtomicBoolean();
    private final AtomicBoolean open = new AtomicBoolean(true);
    final List<String> sent = new CopyOnWriteArrayList<>();
    final AtomicReference<CloseStatus> closeStatus = new AtomicReference<>();
    final AtomicInteger pings = new AtomicInteger();
    final AtomicBoolean lost = new AtomicBoolean();

    RecordingSession(
        String id, UUID roomId, CountDownLatch firstSendStarted, CountDownLatch releaseFirstSend) {
      this.id = id;
      this.uri = URI.create("ws://localhost:8080/ws/rooms/" + roomId);
      this.firstSendStarted = firstSendStarted;
      this.releaseFirstSend = releaseFirstSend;
    }

    @Override
    public String getId() {
      return id;
    }

    @Override
    public URI getUri() {
      return uri;
    }

    @Override
    public HttpHeaders getHandshakeHeaders() {
      return HttpHeaders.EMPTY;
    }

    @Override
    public Map<String, Object> getAttributes() {
      return Map.of();
    }

    @Override
    public Principal getPrincipal() {
      return null;
    }

    @Override
    public InetSocketAddress getLocalAddress() {
      return null;
    }

    @Override
    public InetSocketAddress getRemoteAddress() {
      return null;
    }

    @Override
    public String getAcceptedProtocol() {
      return null;
    }

    @Override
    public void setTextMessageSizeLimit(int messageSizeLimit) {}

    @Override
    public int getTextMessageSizeLimit() {
      return 65536;
    }

    @Override
    public void setBinaryMessageSizeLimit(int messageSizeLimit) {}

    @Override
    public int getBinaryMessageSizeLimit() {
      return 65536;
    }

    @Override
    public List<WebSocketExtension> getExtensions() {
      return List.of();
    }

    @Override
    public void sendMessage(WebSocketMessage<?> message) throws IOException {
      if (firstSendStarted != null && blockedOnce.compareAndSet(false, true)) {
        firstSendStarted.countDown();
        try {
          releaseFirstSend.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      if (lost.get()) {
        throw new IOException("Broken pipe");
      }
      if (message instanceof PingMessage) {
        pings.incrementAndGet();
        return;
      }
      sent.add(String.valueOf(message.getPayload()));
    }

    @Override
    public boolean isOpen() {
      return open.get();
    }

    @Override
    public void close() {
      close(CloseStatus.NORMAL);
    }

    @Override
    public void close(CloseStatus status) {
      open.set(false);
      closeStatus.compareAndSet(null, status);
    }
  }
}
