package io.github.ykisana.olly;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import com.jayway.jsonpath.JsonPath;
import io.github.ykisana.olly.integration.CloudEventTypes;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.Banner;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.Lifecycle;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.json.JsonMapper;

/**
 * End-to-end cluster verification running separate {@code api}, {@code core} and {@code gateway}
 * Spring Boot instances backed by PostgreSQL, Valkey and Apache Kafka.
 */
@Testcontainers
class ClusterSplitRoleTests {
  private static final ParameterizedTypeReference<Map<String, Object>> JSON =
      new ParameterizedTypeReference<>() {};
  private static final ParameterizedTypeReference<List<Map<String, Object>>> JSON_LIST =
      new ParameterizedTypeReference<>() {};
  private static final Duration WAIT = Duration.ofSeconds(20);

  @Container
  static final PostgreSQLContainer POSTGRES =
      new PostgreSQLContainer(DockerImageName.parse("postgres:18"));

  @Container
  static final GenericContainer<?> VALKEY =
      new GenericContainer<>(DockerImageName.parse("valkey/valkey:8-alpine"))
          .withExposedPorts(6379);

  @Container
  static final KafkaContainer KAFKA =
      new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.1"));

  private final JsonMapper json = JsonMapper.builder().build();
  private final HttpClient httpClient = HttpClient.newHttpClient();
  private final InMemorySpanExporter spans = InMemorySpanExporter.create();

  @AfterEach
  void closeHttpClient() {
    httpClient.close();
  }

  @Test
  @SuppressWarnings("unchecked")
  void runsBroadcastPollAcrossApiCoreAndGatewayWithSseGraphQlAndPostgresResult() throws Exception {
    String clusterPrefix = "poll-" + shortId();
    ConfigurableApplicationContext core = null;
    ConfigurableApplicationContext api = null;
    ConfigurableApplicationContext gateway = null;
    try {
      core = startNode("core", clusterPrefix);
      api = startNode("api", clusterPrefix);
      gateway = startNode("gateway", clusterPrefix);

      RestClient apiHttp = restClient(portOf(api));
      RestClient coreHttp = restClient(portOf(core));
      RestClient gatewayHttp = restClient(portOf(gateway));

      // Cluster health indicators report UP for Postgres, Valkey and Kafka on every role.
      for (RestClient nodeHttp : List.of(apiHttp, coreHttp, gatewayHttp)) {
        Map<String, Object> health = nodeHttp.get().uri("/actuator/health").retrieve().body(JSON);
        assertThat(health).containsEntry("status", "UP");
        Map<String, Object> components = (Map<String, Object>) health.get("components");
        assertThat(
                (Map<String, Object>) ((Map<String, Object>) components.get("db")).get("details"))
            .containsEntry("database", "PostgreSQL");
        assertThat((Map<String, Object>) components.get("redis")).containsEntry("status", "UP");
        assertThat((Map<String, Object>) components.get("kafka")).containsEntry("status", "UP");
      }

      // Role isolation: gateway does not serve api routes; api does not serve SSE streams.
      assertThat(
              gatewayHttp
                  .post()
                  .uri("/api/v1/sessions")
                  .contentType(APPLICATION_JSON)
                  .body(Map.of("kind", "poll"))
                  .retrieve()
                  .toBodilessEntity()
                  .getStatusCode())
          .isEqualTo(HttpStatus.NOT_FOUND);

      // Create and open a poll on api.
      String sessionId =
          (String)
              apiHttp
                  .post()
                  .uri("/api/v1/sessions")
                  .contentType(APPLICATION_JSON)
                  .body(Map.of("kind", "poll"))
                  .retrieve()
                  .body(JSON)
                  .get("id");
      String interactionId =
          (String)
              apiHttp
                  .post()
                  .uri("/api/v1/sessions/{id}/interactions", sessionId)
                  .contentType(APPLICATION_JSON)
                  .body(
                      Map.of(
                          "kind",
                          "poll",
                          "definition",
                          Map.of(
                              "question", "Tea or coffee?", "options", List.of("Tea", "Coffee"))))
                  .retrieve()
                  .body(JSON)
                  .get("id");

      assertThat(
              apiHttp
                  .get()
                  .uri("/api/v1/interactions/{id}/tally/stream", interactionId)
                  .header("Accept", "text/event-stream")
                  .retrieve()
                  .toBodilessEntity()
                  .getStatusCode())
          .isEqualTo(HttpStatus.NOT_FOUND);

      apiHttp
          .post()
          .uri("/api/v1/interactions/{id}/open", interactionId)
          .retrieve()
          .toBodilessEntity();

      // Wait for the zero counts that api publishes.
      await()
          .atMost(WAIT)
          .untilAsserted(() -> {
            var tally =
                apiHttp
                    .get()
                    .uri("/api/v1/interactions/{id}/tally", interactionId)
                    .retrieve()
                    .toEntity(JSON);
            assertThat(tally.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat((Map<String, Object>) tally.getBody().get("counts"))
                .isEqualTo(Map.of("1", 0, "2", 0));
          });

      // Subscribe on gateway over BOTH SSE and GraphQL WebSocket subscription.
      int gatewayPort = portOf(gateway);
      HttpResponse<Stream<String>> sseResponse =
          httpClient.send(
              HttpRequest.newBuilder(
                      URI.create(
                          "http://127.0.0.1:"
                              + gatewayPort
                              + "/api/v1/interactions/"
                              + interactionId
                              + "/tally/stream"))
                  .header("Accept", "text/event-stream")
                  .build(),
              HttpResponse.BodyHandlers.ofLines());
      try (Stream<String> sseLines = sseResponse.body();
          GraphQlWs gqlWs = connectGraphQlWs(gatewayPort)) {
        assertThat(sseResponse.statusCode()).isEqualTo(200);
        Iterator<String> sseEvents =
            sseLines
                .filter(line -> line.startsWith("data:"))
                .map(line -> line.substring(5))
                .iterator();

        gqlWs.subscribe(
            "subscription($id: ID!) { tallyUpdated(interactionId: $id) { interactionId seq counts } }",
            Map.of("id", interactionId));

        assertThat(nextSseUntil(sseEvents, Map.of("1", 0, "2", 0)))
            .containsEntry("interactionId", interactionId);
        assertThat(gqlWs.nextTallyUntil(Map.of("1", 0, "2", 0)))
            .containsEntry("interactionId", interactionId);

        // Cast votes on api -> Kafka -> core Kafka Streams -> Valkey -> gateway fan-out.
        UUID alice = UUID.randomUUID();
        UUID bob = UUID.randomUUID();
        UUID bobVoteId = UUID.randomUUID();
        castVote(apiHttp, interactionId, UUID.randomUUID(), alice, "1");
        castVote(apiHttp, interactionId, bobVoteId, bob, "2");
        // Retry duplicate voteId and switch Alice's vote from 1 -> 2.
        castVote(apiHttp, interactionId, bobVoteId, bob, "2");
        castVote(apiHttp, interactionId, UUID.randomUUID(), alice, "2");

        Map<String, Object> expectedCounts = Map.of("1", 0, "2", 2);
        assertThat(nextSseUntil(sseEvents, expectedCounts))
            .containsEntry("interactionId", interactionId);
        assertThat(gqlWs.nextTallyUntil(expectedCounts))
            .containsEntry("interactionId", interactionId);
      }

      // Close on api -> core finds the closed poll in Postgres and saves its result.
      apiHttp
          .post()
          .uri("/api/v1/interactions/{id}/close", interactionId)
          .retrieve()
          .toBodilessEntity();

      await()
          .atMost(WAIT)
          .untilAsserted(() -> {
            var result =
                apiHttp
                    .get()
                    .uri("/api/v1/interactions/{id}/result", interactionId)
                    .retrieve()
                    .toEntity(JSON);
            assertThat(result.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat((Map<String, Object>) result.getBody().get("counts"))
                .isEqualTo(Map.of("1", 0, "2", 2));
            assertThat((List<String>) result.getBody().get("winners")).containsExactly("2");
          });
    } finally {
      closeQuietly(gateway);
      closeQuietly(api);
      closeQuietly(core);
    }
  }

  @Test
  void savesTheExactResultWhileNodesStopAndStart() {
    String clusterPrefix = "exact-" + shortId();
    ConfigurableApplicationContext firstCore = null;
    ConfigurableApplicationContext secondCore = null;
    ConfigurableApplicationContext lastCore = null;
    ConfigurableApplicationContext api = null;
    ConfigurableApplicationContext lateApi = null;
    try {
      firstCore = startNode("core", clusterPrefix);
      secondCore = startNode("core", clusterPrefix);
      api = startNode("api", clusterPrefix);
      RestClient apiHttp = restClient(portOf(api));

      // With both cores running, only one of them saves the result and awards the points, and each
      // event reaches webhooks once.
      Object webhookId = createWebhook(apiHttp);
      String quizSession = createSession(apiHttp, "quiz");
      String quiz =
          openInteraction(
              apiHttp,
              quizSession,
              "quiz",
              Map.of(
                  "question", "Capital of Japan?",
                  "options", List.of("Osaka", "Tokyo"),
                  "correctOption", "2"));
      castVotes(apiHttp, quiz, 10, "2");
      close(apiHttp, quiz);
      assertThat(awaitResultCounts(apiHttp, quiz)).isEqualTo(Map.of("1", 0, "2", 10));
      assertThat(leaderboardScores(apiHttp, quizSession))
          .hasSize(10)
          .allSatisfy(score -> assertThat(score).isBetween(500, 1000));
      await()
          .atMost(WAIT)
          .untilAsserted(() ->
              assertThat(queuedEventTypes(apiHttp, webhookId))
                  .containsExactlyInAnyOrder(
                      CloudEventTypes.SESSION_CREATED,
                      CloudEventTypes.INTERACTION_OPENED,
                      CloudEventTypes.INTERACTION_CLOSED,
                      CloudEventTypes.INTERACTION_RESULT_FINALIZED));

      // No core runs when this poll closes, and the api node that closes it started after it
      // opened.
      String poll =
          openInteraction(
              apiHttp,
              createSession(apiHttp, "poll"),
              "poll",
              Map.of("question", "Tea or coffee?", "options", List.of("Tea", "Coffee")));
      castVotes(apiHttp, poll, 30, "1");
      firstCore.close();
      castVotes(apiHttp, poll, 20, "2");
      secondCore.close();
      lateApi = startNode("api", clusterPrefix);
      RestClient lateApiHttp = restClient(portOf(lateApi));
      castVotes(lateApiHttp, poll, 10, "1");
      close(lateApiHttp, poll);
      lastCore = startNode("core", clusterPrefix);

      assertThat(awaitResultCounts(apiHttp, poll)).isEqualTo(Map.of("1", 40, "2", 20));
    } finally {
      closeQuietly(api);
      closeQuietly(lateApi);
      closeQuietly(firstCore);
      closeQuietly(secondCore);
      closeQuietly(lastCore);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void playsPromptRoomWithCrossNodeWsTicketsAndSurvivesLiveCoreFailover() throws Exception {
    String clusterPrefix = "room-" + shortId();
    ConfigurableApplicationContext core1 = null;
    ConfigurableApplicationContext core2 = null;
    ConfigurableApplicationContext api = null;
    ConfigurableApplicationContext gateway = null;
    try {
      core1 = startNode("core", clusterPrefix);
      api = startNode("api", clusterPrefix);
      gateway = startNode("gateway", clusterPrefix);

      RestClient apiHttp = restClient(portOf(api));
      int gatewayPort = portOf(gateway);

      // Create session, open room and join players on api -> Kafka -> core1 -> Valkey reply -> api.
      Map<String, Object> session =
          apiHttp
              .post()
              .uri("/api/v1/sessions")
              .contentType(APPLICATION_JSON)
              .body(Map.of("kind", "prompt"))
              .retrieve()
              .body(JSON);
      String sessionId = (String) session.get("id");
      String joinCode = (String) session.get("joinCode");

      Map<String, Object> opened =
          apiHttp.post().uri("/api/v1/sessions/{id}/room", sessionId).retrieve().body(JSON);
      String roomId = (String) opened.get("roomId");
      String hostToken = (String) opened.get("hostToken");

      Map<String, Object> alice = joinRoom(apiHttp, joinCode, "Alice");
      Map<String, Object> bob = joinRoom(apiHttp, joinCode, "Bob");
      Map<String, Object> carol = joinRoom(apiHttp, joinCode, "Carol");

      // Mint single-use WS tickets on api (stored in Valkey) and redeem on gateway (atomic GETDEL).
      String hostTicket = mintWsTicket(apiHttp, roomId, hostToken);
      String aliceTicket = mintWsTicket(apiHttp, roomId, (String) alice.get("resumeToken"));
      String bobTicket = mintWsTicket(apiHttp, roomId, (String) bob.get("resumeToken"));
      String carolTicket = mintWsTicket(apiHttp, roomId, (String) carol.get("resumeToken"));

      try (RoomWs hostWs = connectRoomWs(gatewayPort, roomId, hostTicket);
          RoomWs aliceWs = connectRoomWs(gatewayPort, roomId, aliceTicket);
          RoomWs bobWs = connectRoomWs(gatewayPort, roomId, bobTicket);
          RoomWs carolWs = connectRoomWs(gatewayPort, roomId, carolTicket)) {
        // Replaying an already-consumed ticket on gateway fails.
        try (RoomWs replay = openRawRoomWs(gatewayPort, roomId)) {
          replay.send(Map.of("type", "hello", "ticket", aliceTicket));
          assertThat(replay.next())
              .containsEntry("type", "error")
              .containsEntry("code", "UNAUTHORIZED");
          assertThat(replay.awaitCloseCode()).isEqualTo(4401);
        }

        // Start round 1 on gateway -> Kafka -> core1 -> Valkey -> gateway.
        hostWs.sendInput(
            "start_round",
            Map.of("prompt", "Best terrible invention?", "submitSeconds", 60, "voteSeconds", 60));
        aliceWs.awaitPhase("SUBMITTING");
        bobWs.awaitPhase("SUBMITTING");
        carolWs.awaitPhase("SUBMITTING");

        // Alice submits while core1 owns the room.
        String aliceSubmitId = aliceWs.sendInput("submit", Map.of("text", "Inflatable dartboard"));
        assertThat(aliceWs.awaitAck(aliceSubmitId)).containsEntry("inputId", aliceSubmitId);

        // Live failover: stop core1 mid-round and boot a brand-new core2 sharing only
        // Postgres + Valkey + Kafka.
        core1.close();
        core1 = null;
        core2 = startNode("core", clusterPrefix);

        // Bob and Carol finish submitting on the existing gateway WebSockets; core2 hydrates
        // Alice's submission from RedisRoomStateStore and transitions the round to VOTING.
        bobWs.sendInput("submit", Map.of("text", "Solar-powered flashlight"));
        carolWs.sendInput("submit", Map.of("text", "Waterproof tea bag"));

        Map<String, Object> aliceVoting = aliceWs.awaitPhase("VOTING");
        bobWs.awaitPhase("VOTING");
        carolWs.awaitPhase("VOTING");

        List<Map<String, Object>> subs = (List<Map<String, Object>>) aliceVoting.get("submissions");
        assertThat(subs).hasSize(3);
        String bobSubId = findSubmissionId(subs, "Solar-powered flashlight");
        String carolSubId = findSubmissionId(subs, "Waterproof tea bag");

        // Players vote -> core2 reveals and persists scores to PostgreSQL leaderboard.
        aliceWs.sendInput("vote", Map.of("submissionId", bobSubId));
        bobWs.sendInput("vote", Map.of("submissionId", carolSubId));
        carolWs.sendInput("vote", Map.of("submissionId", bobSubId));

        Map<String, Object> hostReveal = hostWs.awaitPhase("REVEAL");
        aliceWs.awaitPhase("REVEAL");
        assertThat((List<String>) hostReveal.get("winners")).containsExactly(bobSubId);

        List<Map<String, Object>> board =
            apiHttp
                .get()
                .uri("/api/v1/sessions/{id}/leaderboard", sessionId)
                .retrieve()
                .body(JSON_LIST);
        assertThat(board).hasSize(2);
        assertThat(board.get(0))
            .containsEntry("participantId", bob.get("participantId"))
            .containsEntry("score", 400)
            .containsEntry("rank", 1);
        assertThat(board.get(1))
            .containsEntry("participantId", carol.get("participantId"))
            .containsEntry("score", 100)
            .containsEntry("rank", 2);

        // Round 2 with a 1-second deadline proves core2 resumes absolute Valkey ZSET deadlines.
        hostWs.sendInput(
            "start_round", Map.of("prompt", "Speed round", "submitSeconds", 1, "voteSeconds", 60));
        aliceWs.awaitPhase("SUBMITTING");
        bobWs.awaitPhase("SUBMITTING");
        aliceWs.sendInput("submit", Map.of("text", "Edible umbrella"));
        bobWs.sendInput("submit", Map.of("text", "Loud library bell"));
        // Carol intentionally does not submit; core2's deadline tick advances SUBMITTING -> VOTING.
        Map<String, Object> timedVoting = hostWs.awaitPhase("VOTING");
        assertThat((Integer) timedVoting.get("round")).isEqualTo(2);
      }
    } finally {
      closeQuietly(gateway);
      closeQuietly(api);
      closeQuietly(core2);
      closeQuietly(core1);
    }
  }

  @Test
  void aTraceFollowsARoomCommandFromApiToCore() {
    String clusterPrefix = "trace-" + shortId();
    String traceId = UUID.randomUUID().toString().replace("-", "");
    ConfigurableApplicationContext core = null;
    ConfigurableApplicationContext api = null;
    try {
      core = startNode("core", clusterPrefix);
      api = startNode("api", clusterPrefix);
      RestClient apiHttp = restClient(portOf(api));
      String sessionId = createSession(apiHttp, "prompt");

      apiHttp
          .post()
          .uri("/api/v1/sessions/{id}/room", sessionId)
          .header("traceparent", "00-" + traceId + "-00f067aa0ba902b7-01")
          .retrieve()
          .toBodilessEntity();

      await()
          .atMost(WAIT)
          .untilAsserted(() -> {
            SpanData process = span(traceId, "process on core");
            SpanData send = span(traceId, "send to core");
            SpanData command = span(traceId, "room open");
            assertThat(process.getResource().getAttributes().asMap()).containsValue("olly-core");
            assertThat(process.getParentSpanId()).isEqualTo(send.getSpanId());
            assertThat(send.getResource().getAttributes().asMap()).containsValue("olly-api");
            assertThat(send.getParentSpanId()).isEqualTo(command.getSpanId());
          });

      String poll =
          openInteraction(
              apiHttp,
              createSession(apiHttp, "poll"),
              "poll",
              Map.of("question", "Tea or coffee?", "options", List.of("Tea", "Coffee")));
      castVotes(apiHttp, poll, 3, "1");
      close(apiHttp, poll);
      awaitResultCounts(apiHttp, poll);
      assertThat(spans.getFinishedSpanItems())
          .as("traces of background work")
          .filteredOn(span -> !span.getParentSpanContext().isValid())
          .extracting(SpanData::getName)
          .allMatch(name -> name.startsWith("http "));
    } finally {
      closeQuietly(api);
      closeQuietly(core);
    }
  }

  @Test
  void aRoomBeingOpenedGetsItsTokenWhileItsNodeStops() throws Exception {
    String clusterPrefix = "stop-" + shortId();
    String traceId = UUID.randomUUID().toString().replace("-", "");
    ConfigurableApplicationContext core = null;
    ConfigurableApplicationContext api = null;
    try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
      core = startNode("core", clusterPrefix);
      api = startNode("api", clusterPrefix);
      int apiPort = portOf(api);
      RestClient apiHttp = restClient(apiPort);
      String sessionId = createSession(apiHttp, "prompt");
      Lifecycle engine = core.getBean("roomEngine", Lifecycle.class);

      engine.stop(); // The command waits in Kafka until it starts again.
      Future<Map<String, Object>> opened =
          threads.submit(() ->
              apiHttp
                  .post()
                  .uri("/api/v1/sessions/{id}/room", sessionId)
                  .header("traceparent", "00-" + traceId + "-00f067aa0ba902b7-01")
                  .retrieve()
                  .body(JSON));
      await().atMost(WAIT).untilAsserted(() -> span(traceId, "send to core"));
      ConfigurableApplicationContext stopping = api;
      threads.execute(stopping::close);
      await().atMost(WAIT).until(() -> !acceptsConnections(apiPort));
      engine.start();

      assertThat(opened.get(WAIT.toSeconds(), TimeUnit.SECONDS)).containsKey("hostToken");
    } finally {
      closeQuietly(api);
      closeQuietly(core);
    }
  }

  private static boolean acceptsConnections(int port) {
    try (Socket _ = new Socket("127.0.0.1", port)) {
      return true;
    } catch (IOException e) {
      return false;
    }
  }

  private SpanData span(String traceId, String name) {
    List<SpanData> found =
        spans.getFinishedSpanItems().stream()
            .filter(span -> span.getTraceId().equals(traceId) && span.getName().equals(name))
            .toList();
    assertThat(found).as(name).hasSize(1);
    return found.getFirst();
  }

  private ConfigurableApplicationContext startNode(String role, String prefix) {
    String valkeyUri = "redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379);
    return new SpringApplicationBuilder(OllyApplication.class)
        .bannerMode(Banner.Mode.OFF)
        .registerShutdownHook(false)
        .initializers(context -> context.getBeanFactory().registerSingleton("spanExporter", spans))
        .run(
            "--spring.application.name=olly-" + role,
            "--spring.jmx.enabled=false",
            "--server.port=0",
            "--server.address=127.0.0.1",
            "--olly.mode=cluster",
            "--olly.node.roles=" + role,
            "--olly.pubsub.type=redis",
            "--olly.pubsub.redis.uri=" + valkeyUri,
            "--olly.pubsub.redis.key-prefix=" + prefix,
            "--olly.event-log.type=kafka",
            "--olly.event-log.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
            "--olly.event-log.kafka.topic-prefix=" + prefix,
            "--olly.event-log.kafka.consumer-group=" + prefix + "-core",
            "--olly.event-log.kafka.partitions=6",
            "--olly.event-log.kafka.replication-factor=1",
            "--olly.voting.close-grace=200ms",
            "--olly.integration.allow-private-webhook-urls=true",
            "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "--spring.datasource.username=" + POSTGRES.getUsername(),
            "--spring.datasource.password=" + POSTGRES.getPassword(),
            "--management.endpoint.health.show-details=always",
            "--management.opentelemetry.tracing.export.schedule-delay=100ms",
            "--management.tracing.sampling.probability=1");
  }

  private static int portOf(ConfigurableApplicationContext context) {
    return ((WebServerApplicationContext) context).getWebServer().getPort();
  }

  private static RestClient restClient(int port) {
    return RestClient.builder()
        .baseUrl("http://127.0.0.1:" + port)
        .defaultStatusHandler(status -> true, (request, response) -> {})
        .build();
  }

  private static void closeQuietly(ConfigurableApplicationContext context) {
    if (context != null && context.isActive()) {
      context.close();
    }
  }

  private static String shortId() {
    return UUID.randomUUID().toString().substring(0, 8);
  }

  private void castVote(
      RestClient apiHttp, String interactionId, UUID voteId, UUID participantId, String choice) {
    assertThat(
            apiHttp
                .post()
                .uri("/api/v1/interactions/{id}/votes", interactionId)
                .contentType(APPLICATION_JSON)
                .body(
                    Map.of(
                        "voteId",
                        voteId.toString(),
                        "participantId",
                        participantId.toString(),
                        "choice",
                        choice))
                .retrieve()
                .toBodilessEntity()
                .getStatusCode())
        .isEqualTo(HttpStatus.ACCEPTED);
  }

  private void castVotes(RestClient apiHttp, String interactionId, int votes, String choice) {
    for (int i = 0; i < votes; i++) {
      castVote(apiHttp, interactionId, UUID.randomUUID(), UUID.randomUUID(), choice);
    }
  }

  private static String createSession(RestClient apiHttp, String kind) {
    return (String)
        apiHttp
            .post()
            .uri("/api/v1/sessions")
            .contentType(APPLICATION_JSON)
            .body(Map.of("kind", kind))
            .retrieve()
            .body(JSON)
            .get("id");
  }

  private static String openInteraction(
      RestClient apiHttp, String sessionId, String kind, Map<String, Object> definition) {
    String interactionId =
        (String)
            apiHttp
                .post()
                .uri("/api/v1/sessions/{id}/interactions", sessionId)
                .contentType(APPLICATION_JSON)
                .body(Map.of("kind", kind, "definition", definition))
                .retrieve()
                .body(JSON)
                .get("id");
    apiHttp
        .post()
        .uri("/api/v1/interactions/{id}/open", interactionId)
        .retrieve()
        .toBodilessEntity();
    return interactionId;
  }

  private static void close(RestClient apiHttp, String interactionId) {
    apiHttp
        .post()
        .uri("/api/v1/interactions/{id}/close", interactionId)
        .retrieve()
        .toBodilessEntity();
  }

  private static List<Integer> leaderboardScores(RestClient apiHttp, String sessionId) {
    return apiHttp
        .get()
        .uri("/api/v1/sessions/{id}/leaderboard", sessionId)
        .retrieve()
        .body(new ParameterizedTypeReference<List<Map<String, Object>>>() {})
        .stream()
        .map(entry -> (Integer) entry.get("score"))
        .toList();
  }

  /** Creates a webhook for every event; nothing listens on its port, so deliveries stay queued. */
  private static Object createWebhook(RestClient apiHttp) {
    return apiHttp
        .post()
        .uri("/api/v1/webhooks")
        .contentType(APPLICATION_JSON)
        .body(
            Map.of(
                "url",
                "http://127.0.0.1:1/",
                "description",
                "every event",
                "eventTypes",
                List.of(CloudEventTypes.WILDCARD)))
        .retrieve()
        .body(JSON)
        .get("id");
  }

  private static List<Object> queuedEventTypes(RestClient apiHttp, Object webhookId) {
    return JsonPath.read(
        apiHttp
            .get()
            .uri("/api/v1/webhooks/{id}/deliveries", webhookId)
            .retrieve()
            .body(String.class),
        "$.items[*].eventType");
  }

  private static Object awaitResultCounts(RestClient apiHttp, String interactionId) {
    return await()
        .atMost(WAIT)
        .until(
            () ->
                apiHttp
                    .get()
                    .uri("/api/v1/interactions/{id}/result", interactionId)
                    .retrieve()
                    .toEntity(JSON),
            response -> response.getStatusCode() == HttpStatus.OK)
        .getBody()
        .get("counts");
  }

  private Map<String, Object> joinRoom(RestClient apiHttp, String joinCode, String displayName) {
    return apiHttp
        .post()
        .uri("/api/v1/rooms/join")
        .contentType(APPLICATION_JSON)
        .body(Map.of("joinCode", joinCode, "displayName", displayName))
        .retrieve()
        .body(JSON);
  }

  private String mintWsTicket(RestClient apiHttp, String roomId, String roomToken) {
    Map<String, Object> response =
        apiHttp
            .post()
            .uri("/api/v1/auth/ws-ticket")
            .contentType(APPLICATION_JSON)
            .body(Map.of("roomId", roomId, "roomToken", roomToken))
            .retrieve()
            .body(JSON);
    return (String) response.get("ticket");
  }

  private static String findSubmissionId(List<Map<String, Object>> submissions, String text) {
    return submissions.stream()
        .filter(s -> text.equals(s.get("text")))
        .map(s -> (String) s.get("id"))
        .findFirst()
        .orElseThrow();
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> nextSseUntil(Iterator<String> events, Map<String, Object> counts) {
    long deadline = System.nanoTime() + WAIT.toNanos();
    while (System.nanoTime() < deadline) {
      Map<String, Object> snapshot = json.readValue(events.next(), Map.class);
      if (counts.equals(snapshot.get("counts"))) {
        return snapshot;
      }
    }
    throw new AssertionError("No SSE snapshot with counts " + counts);
  }

  private GraphQlWs connectGraphQlWs(int port) throws Exception {
    GraphQlWs ws = new GraphQlWs();
    ws.socket =
        httpClient
            .newWebSocketBuilder()
            .subprotocols("graphql-transport-ws")
            .buildAsync(URI.create("ws://127.0.0.1:" + port + "/graphql"), ws)
            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
    ws.send(Map.of("type", "connection_init"));
    assertThat(ws.next()).containsEntry("type", "connection_ack");
    return ws;
  }

  private RoomWs connectRoomWs(int port, String roomId, String ticket) throws Exception {
    RoomWs ws = openRawRoomWs(port, roomId);
    ws.send(Map.of("type", "hello", "ticket", ticket));
    assertThat(ws.next()).containsEntry("type", "welcome");
    assertThat(ws.next()).containsEntry("type", "view");
    return ws;
  }

  private RoomWs openRawRoomWs(int port, String roomId) throws Exception {
    RoomWs ws = new RoomWs();
    ws.socket =
        httpClient
            .newWebSocketBuilder()
            .buildAsync(URI.create("ws://127.0.0.1:" + port + "/ws/rooms/" + roomId), ws)
            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
    return ws;
  }

  private final class GraphQlWs implements WebSocket.Listener, AutoCloseable {
    private final BlockingQueue<Map<String, Object>> messages = new LinkedBlockingQueue<>();
    private final StringBuilder partial = new StringBuilder();
    private WebSocket socket;

    void subscribe(String query, Map<String, Object> variables) {
      send(
          Map.of(
              "id", "1",
              "type", "subscribe",
              "payload", Map.of("query", query, "variables", variables)));
    }

    void send(Map<String, Object> message) {
      socket.sendText(json.writeValueAsString(message), true).join();
    }

    Map<String, Object> next() throws InterruptedException {
      Map<String, Object> message = messages.poll(WAIT.toSeconds(), TimeUnit.SECONDS);
      assertThat(message).as("GraphQL WS message within %s", WAIT).isNotNull();
      return message;
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> nextTallyUntil(Map<String, Object> counts) throws InterruptedException {
      long deadline = System.nanoTime() + WAIT.toNanos();
      while (System.nanoTime() < deadline) {
        Map<String, Object> message = next();
        assertThat(message).containsEntry("type", "next");
        Map<String, Object> payload = (Map<String, Object>) message.get("payload");
        Map<String, Object> tally =
            (Map<String, Object>) ((Map<String, Object>) payload.get("data")).get("tallyUpdated");
        if (counts.equals(tally.get("counts"))) {
          return tally;
        }
      }
      throw new AssertionError("No GraphQL tally with counts " + counts);
    }

    @Override
    @SuppressWarnings("unchecked")
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
      partial.append(data);
      if (last) {
        messages.add(json.readValue(partial.toString(), Map.class));
        partial.setLength(0);
      }
      webSocket.request(1);
      return null;
    }

    @Override
    public void close() {
      socket.sendClose(WebSocket.NORMAL_CLOSURE, "").join();
    }
  }

  private final class RoomWs implements WebSocket.Listener, AutoCloseable {
    private final BlockingQueue<Map<String, Object>> messages = new LinkedBlockingQueue<>();
    private final CompletableFuture<Integer> closeCode = new CompletableFuture<>();
    private final StringBuilder partial = new StringBuilder();
    private WebSocket socket;

    void send(Map<String, Object> frame) {
      socket.sendText(json.writeValueAsString(frame), true).join();
    }

    String sendInput(String kind, Map<String, Object> payload) {
      String inputId = UUID.randomUUID().toString();
      send(Map.of("type", "input", "inputId", inputId, "kind", kind, "payload", payload));
      return inputId;
    }

    Map<String, Object> next() throws InterruptedException {
      Map<String, Object> message = messages.poll(WAIT.toSeconds(), TimeUnit.SECONDS);
      assertThat(message).as("Room WS message within %s", WAIT).isNotNull();
      return message;
    }

    Map<String, Object> awaitAck(String inputId) throws InterruptedException {
      long deadline = System.nanoTime() + WAIT.toNanos();
      while (System.nanoTime() < deadline) {
        Map<String, Object> message = next();
        if ("ack".equals(message.get("type")) && inputId.equals(message.get("inputId"))) {
          return message;
        }
      }
      throw new AssertionError("No ack for inputId " + inputId);
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> awaitPhase(String phase) throws InterruptedException {
      long deadline = System.nanoTime() + WAIT.toNanos();
      while (System.nanoTime() < deadline) {
        Map<String, Object> message = next();
        if ("view".equals(message.get("type"))) {
          Map<String, Object> view = (Map<String, Object>) message.get("view");
          if (phase.equals(view.get("phase"))) {
            return view;
          }
        }
      }
      throw new AssertionError("No room view with phase " + phase);
    }

    int awaitCloseCode() throws Exception {
      return closeCode.get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    @Override
    @SuppressWarnings("unchecked")
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
      partial.append(data);
      if (last) {
        messages.add(json.readValue(partial.toString(), Map.class));
        partial.setLength(0);
      }
      webSocket.request(1);
      return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
      closeCode.complete(statusCode);
      return WebSocket.Listener.super.onClose(webSocket, statusCode, reason);
    }

    @Override
    public void close() {
      if (!closeCode.isDone()) {
        try {
          socket.sendClose(WebSocket.NORMAL_CLOSURE, "").join();
        } catch (RuntimeException ignored) {
          // Already closed by server.
        }
      }
    }
  }
}
