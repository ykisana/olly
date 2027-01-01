package io.github.ykisana.olly.room.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.KafkaTopics;
import io.micrometer.observation.ObservationRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InconsistentGroupProtocolException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
@ExtendWith(OutputCaptureExtension.class)
class KafkaRoomRouterTests extends RoomRouterContract {
  @Container
  static final KafkaContainer KAFKA =
      new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.1"));

  private KafkaRoomRouter current;
  private String topic;
  private String group;
  private KafkaTopics topics;

  @Override
  protected RoomRouter createRoomRouter() {
    String suffix = UUID.randomUUID().toString().substring(0, 8);
    topic = "test.rooms." + suffix;
    group = "group-" + suffix;
    topics = new KafkaTopics(KAFKA.getBootstrapServers(), 6, (short) 1);
    current = newRouter();
    return current;
  }

  private KafkaRoomRouter newRouter() {
    return new KafkaRoomRouter(
        KAFKA.getBootstrapServers(), topic, group, topics, ObservationRegistry.NOOP);
  }

  @AfterEach
  void tearDown() {
    if (current != null) {
      current.close();
      current = null;
    }
  }

  @Test
  void skipsRecordsThatArentCommands() {
    List<String> received = new CopyOnWriteArrayList<>();
    current.subscribe((_, command) -> received.add(text(command)));
    Map<String, Object> settings = Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
    try (var producer =
        new KafkaProducer<>(settings, new StringSerializer(), new ByteArraySerializer())) {
      producer.send(new ProducerRecord<>(topic, 0, "not a room", bytes("lost")));
      producer.send(new ProducerRecord<>(topic, 0, null, bytes("lost")));
      producer.send(new ProducerRecord<>(topic, 0, UUID.randomUUID().toString(), null));
      producer.send(new ProducerRecord<>(topic, 0, UUID.randomUUID().toString(), bytes("kept")));
    }

    await().untilAsserted(() -> assertThat(received).containsExactly("kept"));
  }

  @Test
  void deliversACommandAgainBeforeLaterOnesUntilAnInstanceHandlesIt() {
    List<String> tried = new CopyOnWriteArrayList<>();
    List<String> handled = new CopyOnWriteArrayList<>();
    current.subscribe((_, command) -> {
      tried.add(text(command));
      throw new DependencyUnavailableException("store down", null);
    });
    UUID roomId = UUID.randomUUID();
    current.route(roomId, bytes("first"));
    current.route(roomId, bytes("second"));
    await().until(() -> tried.size() >= 3);
    current.close();

    try (KafkaRoomRouter other = newRouter()) {
      other.subscribe((_, command) -> handled.add(text(command)));

      await().untilAsserted(() -> assertThat(handled).containsExactly("first", "second"));
      assertThat(tried).containsOnly("first");
    }
  }

  @Test
  void leavesCommandsToOtherInstancesOnceItHasNoHandler() {
    List<String> handled = new CopyOnWriteArrayList<>();
    current.subscribe((_, _) -> {}).close();
    try (KafkaRoomRouter other = newRouter()) {
      other.subscribe((_, command) -> handled.add(text(command)));

      List<String> sent = IntStream.range(0, 30).mapToObj(String::valueOf).toList();
      sent.forEach(command -> current.route(UUID.randomUUID(), bytes(command)));

      await().untilAsserted(() -> assertThat(handled).containsExactlyInAnyOrderElementsOf(sent));
    }
  }

  @Test
  void receivesAgainAfterItsConsumerFails(CapturedOutput output) {
    topics.ensure(topic);
    List<String> received = new CopyOnWriteArrayList<>();
    CompletableFuture<Void> subscribed;
    Map<String, Object> settings =
        Map.of(
            "bootstrap.servers",
            KAFKA.getBootstrapServers(),
            "group.id",
            group,
            "partition.assignment.strategy",
            RangeAssignor.class.getName());
    // The group refuses the router's consumer while a member shares partitions out another way.
    try (var incompatible =
        new KafkaConsumer<>(settings, new StringDeserializer(), new ByteArrayDeserializer())) {
      incompatible.subscribe(List.of(topic));
      await()
          .until(() -> {
            incompatible.poll(Duration.ofMillis(100));
            return !incompatible.assignment().isEmpty();
          });
      subscribed =
          CompletableFuture.runAsync(
              () -> current.subscribe((_, command) -> received.add(text(command))));
      await()
          .until(() ->
              output.getAll().contains(InconsistentGroupProtocolException.class.getSimpleName()));
    }

    subscribed.join();
    current.route(UUID.randomUUID(), bytes("received"));

    await().untilAsserted(() -> assertThat(received).containsExactly("received"));
  }

  private static byte[] bytes(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  private static String text(byte[] bytes) {
    return new String(bytes, StandardCharsets.UTF_8);
  }

  @Test
  void partitionsRoomsExclusivelyAcrossTwoCoreInstancesInOrder() {
    String suffix = UUID.randomUUID().toString().substring(0, 8);
    String topic = "cluster.rooms." + suffix;
    String group = "cluster-rooms-" + suffix;

    Map<UUID, Set<String>> ownersByRoom = new ConcurrentHashMap<>();
    Map<UUID, List<String>> commandsByRoom = new ConcurrentHashMap<>();
    Set<UUID> core1Rooms = ConcurrentHashMap.newKeySet();
    Set<UUID> core2Rooms = ConcurrentHashMap.newKeySet();

    try (KafkaRoomRouter apiNode =
            new KafkaRoomRouter(
                KAFKA.getBootstrapServers(), topic, group, topics, ObservationRegistry.NOOP);
        KafkaRoomRouter core1 =
            new KafkaRoomRouter(
                KAFKA.getBootstrapServers(), topic, group, topics, ObservationRegistry.NOOP);
        KafkaRoomRouter core2 =
            new KafkaRoomRouter(
                KAFKA.getBootstrapServers(), topic, group, topics, ObservationRegistry.NOOP)) {
      core1.subscribe((roomId, payload) -> {
        core1Rooms.add(roomId);
        ownersByRoom.computeIfAbsent(roomId, _ -> ConcurrentHashMap.newKeySet()).add("core-1");
        commandsByRoom
            .computeIfAbsent(roomId, _ -> new CopyOnWriteArrayList<>())
            .add(new String(payload, StandardCharsets.UTF_8));
      });
      core2.subscribe((roomId, payload) -> {
        core2Rooms.add(roomId);
        ownersByRoom.computeIfAbsent(roomId, _ -> ConcurrentHashMap.newKeySet()).add("core-2");
        commandsByRoom
            .computeIfAbsent(roomId, _ -> new CopyOnWriteArrayList<>())
            .add(new String(payload, StandardCharsets.UTF_8));
      });

      List<UUID> rooms = IntStream.range(0, 18).mapToObj(_ -> UUID.randomUUID()).toList();
      List<String> expectedSequence = List.of("0", "1", "2", "3", "4");
      for (UUID roomId : rooms) {
        for (String seq : expectedSequence) {
          apiNode.route(roomId, seq.getBytes(StandardCharsets.UTF_8));
        }
      }

      await()
          .atMost(Duration.ofSeconds(20))
          .untilAsserted(() -> {
            assertThat(commandsByRoom).hasSize(rooms.size());
            for (UUID roomId : rooms) {
              assertThat(commandsByRoom.get(roomId)).containsExactlyElementsOf(expectedSequence);
              assertThat(ownersByRoom.get(roomId)).hasSize(1);
            }
          });

      assertThat(core1Rooms).isNotEmpty();
      assertThat(core2Rooms).isNotEmpty();
      assertThat(core1Rooms).doesNotContainAnyElementsOf(core2Rooms);
    }
  }
}
