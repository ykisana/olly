package io.github.ykisana.olly.room.ws;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.github.ykisana.olly.room.RoomProjection;
import io.github.ykisana.olly.room.RoomService;
import io.github.ykisana.olly.room.RoomUpdate;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.test.scheduler.VirtualTimeScheduler;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.JsonNodeFactory;

@Timeout(30)
class RoomFeedsTests {
  private static final JsonMapper JSON = JsonMapper.builder().build();

  private final UUID roomId = UUID.randomUUID();
  private final RoomService rooms = mock(RoomService.class);
  private final OneThreadPubSub pubSub = new OneThreadPubSub();
  private final VirtualTimeScheduler time = VirtualTimeScheduler.create();
  private final RoomFeeds feeds = new RoomFeeds(rooms, pubSub, JSON, time);

  @Test
  void aSlowRoomHoldsUpNeitherOtherRoomsNorOtherChannels() {
    UUID slowId = UUID.randomUUID();
    CountDownLatch read = new CountDownLatch(1);
    when(rooms.project(slowId))
        .thenAnswer(_ -> {
          read.await();
          return version(slowId, 2);
        });
    when(rooms.project(roomId)).thenReturn(version(roomId, 2));
    List<Long> slow = follow(slowId);
    List<Long> quick = follow(roomId);
    List<String> replies = new CopyOnWriteArrayList<>();
    pubSub.subscribe("replies", payload -> replies.add(new String(payload)));

    announce(slowId, 2);
    announce(roomId, 2);
    pubSub.publish("replies", "ack".getBytes());

    await().untilAsserted(() -> assertThat(quick).containsExactly(2L));
    assertThat(replies).containsExactly("ack");
    assertThat(slow).isEmpty();
    read.countDown();
    await().untilAsserted(() -> assertThat(slow).containsExactly(2L));
  }

  @Test
  void catchesUpWithVersionsAnnouncedDuringARead() throws Exception {
    CountDownLatch reading = new CountDownLatch(1);
    CountDownLatch read = new CountDownLatch(1);
    when(rooms.project(roomId))
        .thenAnswer(_ -> {
          reading.countDown();
          read.await();
          return version(roomId, 2);
        })
        .thenReturn(version(roomId, 5));
    List<Long> first = follow(roomId);

    announce(roomId, 2);
    reading.await();
    List<Long> late = follow(roomId);
    announce(roomId, 3);
    announce(roomId, 5);
    announce(roomId, 4);
    read.countDown();

    await().untilAsserted(() -> assertThat(first).containsExactly(2L, 5L));
    await().untilAsserted(() -> assertThat(late).endsWith(5L));
  }

  @Test
  void readsAgainAfterAFailure() {
    when(rooms.project(roomId))
        .thenThrow(new DependencyUnavailableException("no answer", null))
        .thenReturn(version(roomId, 2));
    List<Long> seen = follow(roomId);

    announce(roomId, 2);

    await().untilAsserted(() -> assertThat(seen).containsExactly(2L));
  }

  @Test
  void catchesUpWithAVersionWhoseAnnouncementGotLost() {
    when(rooms.project(roomId)).thenReturn(version(roomId, 2));
    List<Long> seen = follow(roomId);

    time.advanceTimeBy(RoomFeeds.CHECK_INTERVAL);

    await().untilAsserted(() -> assertThat(seen).containsExactly(2L));
  }

  @Test
  void aFollowerWhoFailsKeepsNothingFromTheOthers() {
    when(rooms.project(roomId)).thenReturn(version(roomId, 2));
    List<Long> before = follow(roomId);
    feeds.follow(
        roomId,
        _ -> {
          throw new IllegalStateException("can't show this");
        });
    List<Long> after = follow(roomId);

    announce(roomId, 2);

    await().untilAsserted(() -> assertThat(before).containsExactly(2L));
    await().untilAsserted(() -> assertThat(after).containsExactly(2L));
  }

  @Test
  void followsARoomAgainAfterEveryoneLeft() {
    when(rooms.project(roomId)).thenReturn(version(roomId, 2));
    List<Long> left = new CopyOnWriteArrayList<>();
    feeds.follow(roomId, room -> left.add(room.version())).close();

    List<Long> back = follow(roomId);
    announce(roomId, 2);

    await().untilAsserted(() -> assertThat(back).containsExactly(2L));
    assertThat(left).isEmpty();
  }

  private List<Long> follow(UUID room) {
    List<Long> seen = new CopyOnWriteArrayList<>();
    feeds.follow(room, projection -> seen.add(projection.version()));
    return seen;
  }

  private void announce(UUID room, long version) {
    pubSub.publish(
        RoomUpdate.channel(room),
        JSON.writeValueAsBytes(new RoomUpdate(room, version, Instant.EPOCH)));
  }

  private static Optional<RoomProjection> version(UUID room, long version) {
    return Optional.of(
        new RoomProjection(room, version, null, _ -> JsonNodeFactory.instance.objectNode()));
  }

  /** Brings every message on the caller's thread, one after the other. */
  private static final class OneThreadPubSub implements PubSub {
    private final Map<String, List<Consumer<byte[]>>> listeners = new ConcurrentHashMap<>();

    @Override
    public void publish(String channel, byte[] payload) {
      listeners.getOrDefault(channel, List.of()).forEach(listener -> listener.accept(payload));
    }

    @Override
    public Subscription subscribe(String channel, Consumer<byte[]> listener) {
      listeners.computeIfAbsent(channel, _ -> new CopyOnWriteArrayList<>()).add(listener);
      return () -> listeners.get(channel).remove(listener);
    }
  }
}
