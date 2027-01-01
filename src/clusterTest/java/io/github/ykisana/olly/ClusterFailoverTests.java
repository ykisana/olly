package io.github.ykisana.olly;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tools.jackson.databind.JsonNode;

/**
 * Makes one container of the running cluster in {@code deploy/cluster} fail while people take part,
 * and checks that Olly recovers without it.
 */
class ClusterFailoverTests {
  private static final OllyClient olly =
      new OllyClient(System.getenv().getOrDefault("OLLY_URL", "http://localhost:8080"));
  private static final AtomicInteger players = new AtomicInteger();

  @ParameterizedTest
  @EnumSource
  void countsEveryVoteOnce(Fault fault) throws Exception {
    String poll = openPoll();
    Map<String, Integer> cast = new ConcurrentHashMap<>();
    AtomicReferenceArray<JsonNode> live = new AtomicReferenceArray<>(3);
    try (Crowd viewers = new Crowd(live.length(), viewer -> watch(poll, live, viewer));
        Crowd voters =
            new Crowd(8, voter -> cast.merge(vote(poll, voter % 2 == 0), 1, Integer::sum))) {
      voters.awaitTurns(10);
      await().until(() -> live.get(0) != null && live.get(1) != null && live.get(2) != null);
      int ended = viewers.turnsTaken();
      Instant start = Instant.now();
      try (Fault.Repair _ = fault.cause()) {
        String other = openPoll();
        vote(other, false);
        voters.awaitTurns(5);
        voters.stop();

        await()
            .atMost(Duration.ofSeconds(60))
            .untilAsserted(() -> {
              for (int viewer = 0; viewer < live.length(); viewer++) {
                assertThat(counts(live.get(viewer))).isEqualTo(cast);
              }
            });
        report(fault, start, "every vote was counted live");
        if (fault == Fault.KILLED_GATEWAY) {
          assertThat(viewers.turnsTaken()).as("connections ended").isGreaterThan(ended);
        }
        assertThat(counts(close(poll))).isEqualTo(cast);
        assertThat(counts(close(other))).isEqualTo(Map.of("1", 1, "2", 0));
      }
    }
  }

  @ParameterizedTest
  @EnumSource(mode = EnumSource.Mode.EXCLUDE, names = "KILLED_GATEWAY")
  void keepsEveryoneWhoJoinedARoom(Fault fault) throws Exception {
    // Enough for both cores to own some.
    List<JsonNode> rooms = new ArrayList<>();
    List<List<String>> joined = new ArrayList<>();
    for (int i = 0; i < 16; i++) {
      rooms.add(openRoom());
      joined.add(new ArrayList<>());
    }
    try (Crowd joiners = new Crowd(rooms.size(), i -> joined.get(i).add(join(rooms.get(i))))) {
      joiners.awaitTurns(5);
      Instant start = Instant.now();
      try (Fault.Repair _ = fault.cause()) {
        joiners.awaitTurns(5);
        report(fault, start, "everyone could join again");
        joiners.stop();

        for (int i = 0; i < rooms.size(); i++) {
          assertThat(players(rooms.get(i))).doesNotHaveDuplicates().containsAll(joined.get(i));
        }
      }
    }
  }

  private static void report(Fault fault, Instant start, String recovery) {
    System.out.printf(
        "%s: %s after %d s%n", fault, recovery, Duration.between(start, Instant.now()).toSeconds());
  }

  private static String openPoll() throws InterruptedException {
    Map<String, Object> question = Map.of("question", "Tea?", "options", List.of("Yes", "No"));
    return OllyClient.untilAnswered(() -> {
      Optional<JsonNode> session = olly.trySend(olly.post("sessions", Map.of("kind", "poll")));
      if (session.isEmpty()) {
        return Optional.empty();
      }
      Optional<JsonNode> poll =
          olly.trySend(
              olly.post(
                  "sessions/" + id(session.get()) + "/interactions",
                  Map.of("kind", "poll", "definition", question)));
      if (poll.isEmpty()) {
        return Optional.empty();
      }
      return olly.trySend(olly.post("interactions/" + id(poll.get()) + "/open", Map.of()))
          .map(ClusterFailoverTests::id);
    });
  }

  /**
   * Votes as a new participant, who may change their vote. Then the first vote arrives again, as if
   * its answer got lost, which mustn't undo the change.
   *
   * @return the choice that counts
   */
  private static String vote(String poll, boolean change) throws InterruptedException {
    String participant = OllyClient.newId();
    HttpRequest.Builder first = ballot(poll, participant, "1");
    olly.send(first);
    if (!change) {
      return "1";
    }
    olly.send(ballot(poll, participant, "2"));
    olly.send(first);
    return "2";
  }

  private static HttpRequest.Builder ballot(String poll, String participant, String choice) {
    return olly.post(
        "interactions/" + poll + "/votes",
        Map.of("voteId", OllyClient.newId(), "participantId", participant, "choice", choice));
  }

  /** Follows the live counts until the connection ends. */
  private static void watch(String poll, AtomicReferenceArray<JsonNode> live, int viewer)
      throws InterruptedException {
    try {
      olly.follow(
          "interactions/" + poll + "/tally/stream",
          tally ->
              live.accumulateAndGet(viewer, tally, (a, b) -> a == null || seq(b) > seq(a) ? b : a));
    } catch (IOException | UncheckedIOException e) {
      // The gateway stopped, so the viewer connects again.
    }
  }

  private static JsonNode close(String poll) throws InterruptedException {
    return OllyClient.untilAnswered(() -> {
      olly.trySend(olly.post("interactions/" + poll + "/close", Map.of()), 409);
      return olly.trySend(olly.get("interactions/" + poll + "/result"), 404);
    });
  }

  private static JsonNode openRoom() throws InterruptedException {
    JsonNode session = olly.send(olly.post("sessions", Map.of("kind", "prompt")));
    return olly.send(olly.post("sessions/" + id(session) + "/room", Map.of()));
  }

  /**
   * Joins as someone new each time, because an unanswered join may still happen.
   *
   * @return the name of the one who's certain to be in the room
   */
  private static String join(JsonNode room) throws InterruptedException {
    String joinCode = room.get("joinCode").stringValue();
    return OllyClient.untilAnswered(() -> {
      String name = "Player " + players.incrementAndGet();
      return olly.trySend(
              olly.post("rooms/join", Map.of("joinCode", joinCode, "displayName", name)), 409)
          .map(_ -> name);
    });
  }

  private static List<String> players(JsonNode room) throws InterruptedException {
    JsonNode host =
        olly.send(
            olly.get("rooms/" + room.get("roomId").stringValue() + "/view")
                .header("X-Room-Token", room.get("hostToken").stringValue()));
    return host.get("view")
        .get("players")
        .valueStream()
        .map(player -> player.get("displayName").stringValue())
        .toList();
  }

  private static String id(JsonNode node) {
    return node.get("id").stringValue();
  }

  private static long seq(JsonNode tally) {
    return tally.get("seq").longValue();
  }

  private static Map<String, Integer> counts(JsonNode tally) {
    Map<String, Integer> counts = new HashMap<>();
    tally.get("counts").properties().forEach(c -> counts.put(c.getKey(), c.getValue().intValue()));
    return counts;
  }
}
