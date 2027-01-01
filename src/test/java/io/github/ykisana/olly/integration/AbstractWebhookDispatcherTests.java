package io.github.ykisana.olly.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpServer;
import io.github.ykisana.olly.Ids;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.PageRequest;
import io.github.ykisana.olly.identity.Tenant;
import io.github.ykisana.olly.identity.TenantScope;
import io.github.ykisana.olly.identity.TenantService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntUnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(
    properties = {
      "olly.integration.allow-private-webhook-urls=true",
      "olly.integration.circuit-failure-threshold=3",
      "olly.integration.delivery-retention=30d"
    })
abstract class AbstractWebhookDispatcherTests {
  @Autowired WebhookService webhookService;
  @Autowired WebhookRepository webhooks;
  @Autowired WebhookDeliveryRepository deliveries;
  @Autowired WebhookUrlValidator urlValidator;
  @Autowired TenantService tenants;
  @Autowired PlatformTransactionManager database;
  @Autowired TransactionTemplate transactions;
  @Autowired OllyProperties olly;
  @Autowired JsonMapper json;

  /** Replaces the application's own dispatcher, so only the ones started here send anything. */
  @MockitoBean WebhookDispatcher disabled;

  private final List<String> received = new CopyOnWriteArrayList<>();
  private final List<String> paths = new CopyOnWriteArrayList<>();
  private final CountDownLatch released = new CountDownLatch(1);
  private final List<WebhookDispatcher> dispatchers = new ArrayList<>();

  /** How long the next transaction takes to commit. */
  private volatile Duration slowCommit = Duration.ZERO;

  /** Runs each time a dispatcher has claimed deliveries, before it sends them. */
  private volatile Runnable afterClaim = () -> {};

  private volatile Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
  private final Clock clock = ((InstantSource) () -> now).withZone(ZoneOffset.UTC);
  private HttpServer receiver;
  private WebhookSender sender;
  private Tenant tenant;

  @BeforeEach
  void startReceiver() throws IOException {
    receiver = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    receiver.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    receiver.start();
    sender = new WebhookSender(urlValidator);
    tenant = tenants.create("wh-send-" + UUID.randomUUID().toString().substring(0, 8), "Sender");
  }

  @AfterEach
  void stop() throws IOException {
    released.countDown();
    dispatchers.forEach(WebhookDispatcher::stop);
    sender.close();
    receiver.stop(0);
    webhooks.deleteAll();
  }

  @Test
  void sendsEachDeliveryOnceWhenTwoInstancesDispatch() {
    respond("/hook", _ -> 200);
    List<String> events = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      UUID webhook = webhook("/hook");
      for (int j = 0; j < 20; j++) {
        events.add(queue(webhook).getEventId());
      }
    }

    startDispatcher();
    startDispatcher();

    await().untilAsserted(() -> assertThat(received).containsAll(events));
    dispatchers.forEach(WebhookDispatcher::stop);
    assertThat(received).containsExactlyInAnyOrderElementsOf(events);
  }

  @Test
  void sendsADeliveryAgainWhenItsInstanceDoesNotFinishAndIgnoresTheLateOutcome() {
    respond("/hook", request -> request == 1 ? afterRelease(500) : 200);
    WebhookDelivery delivery = queue(webhook("/hook"));
    startDispatcher();
    await().untilAsserted(() -> assertThat(received).hasSize(1));

    now = now.plus(WebhookDispatcher.LEASE);
    startDispatcher();
    await().untilAsserted(() -> assertDelivered(delivery));
    released.countDown();
    dispatchers.forEach(WebhookDispatcher::stop);

    assertDelivered(delivery);
    assertThat(webhooks.findById(delivery.getWebhookId()).orElseThrow().getConsecutiveFailures())
        .isZero();
  }

  @Test
  void doesNotStartSendingWhenTheLeaseIsNearlyOver() {
    respond("/hook", _ -> 200);
    queue(webhook("/hook"));
    slowCommit = WebhookDispatcher.LEASE.minusSeconds(5);

    startDispatcher();

    await().during(Duration.ofMillis(500)).until(received::isEmpty);
    now = now.plusSeconds(5);
    await().untilAsserted(() -> assertThat(received).hasSize(1));
  }

  @Test
  void aBacklogThatKeepsMovingDoesNotHoldUpOtherWebhooks() {
    Semaphore answers = new Semaphore(0);
    respond(
        "/busy",
        _ -> {
          answers.acquireUninterruptibly();
          return 200;
        });
    respond("/other", _ -> 200);
    UUID busy = webhook("/busy");
    for (int i = 0; i < 5; i++) {
      queue(busy);
    }
    startDispatcher();
    await().untilAsserted(() -> assertThat(received).hasSize(5));
    // The webhook never stays at its limit, because older requests finish during every claim.
    afterClaim =
        () -> {
          answers.release(5);
          LockSupport.parkNanos(Duration.ofMillis(100).toNanos());
        };

    transactions.executeWithoutResult(_ -> {
      for (int i = 0; i < 60; i++) {
        queue(busy);
      }
      now = now.plusMillis(1);
      queue(webhook("/other"));
    });

    await().untilAsserted(() -> assertThat(paths).contains("/other"));
    assertThat(paths.indexOf("/other")).isLessThanOrEqualTo(10);
    answers.release(60);
  }

  @Test
  void aSlowReceiverDoesNotHoldUpOtherWebhooks() {
    respond("/slow", _ -> afterRelease(200));
    respond("/fast", _ -> 200);
    UUID slow = webhook("/slow");
    for (int i = 0; i < WebhookDispatcher.MAX_SENDS + 10; i++) {
      queue(slow);
    }
    startDispatcher();
    await()
        .untilAsserted(() -> assertThat(received).hasSize(WebhookDispatcher.MAX_SENDS_PER_WEBHOOK));

    now = now.plusMillis(1);
    WebhookDelivery fast = queue(webhook("/fast"));

    await().untilAsserted(() -> assertDelivered(fast));
    assertThat(received).hasSize(WebhookDispatcher.MAX_SENDS_PER_WEBHOOK + 1);
  }

  @Test
  void aLateSuccessDoesNotCloseTheCircuit() {
    respond("/hook", request -> request == 1 ? afterRelease(200) : 500);
    UUID webhook = webhook("/hook");
    WebhookDelivery late = queue(webhook);
    startDispatcher();
    await().untilAsserted(() -> assertThat(received).hasSize(1));
    for (int i = 0; i < 3; i++) {
      queue(webhook);
    }
    await().until(() -> isCircuitOpen(webhook));

    released.countDown();

    await().untilAsserted(() -> assertDelivered(late));
    assertThat(isCircuitOpen(webhook)).isTrue();
  }

  @Test
  void stoppingSavesTheOutcomeOfARequestThatIsBeingSent() {
    respond(
        "/hook",
        _ -> {
          Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().factory())
              .schedule(released::countDown, 500, TimeUnit.MILLISECONDS);
          return afterRelease(200);
        });
    WebhookDelivery delivery = queue(webhook("/hook"));
    WebhookDispatcher dispatcher = startDispatcher();
    await().untilAsserted(() -> assertThat(received).hasSize(1));

    dispatcher.stop();

    assertDelivered(delivery);
  }

  @Test
  void deletesDeliveriesOnceTheirRetentionIsOver() {
    UUID webhook = webhook("/hook");
    UUID pending = queue(webhook).getId();
    WebhookDelivery delivered = queue(webhook);
    delivered.markDelivered(200, now);
    WebhookDelivery failed = queue(webhook);
    failed.markFailedWithoutAttempt("Webhook is disabled", now);
    WebhookDelivery deliveredLater = queue(webhook);
    deliveredLater.markDelivered(200, now.plusSeconds(1));
    deliveries.saveAll(List.of(delivered, failed, deliveredLater));

    var cleanup = new WebhookDeliveryCleanup(deliveries, transactions, olly, clock);
    now = now.plus(Duration.ofDays(30));
    cleanup.deleteExpired();
    assertThat(deliveries.count()).isEqualTo(4);
    now = now.plusMillis(1);
    cleanup.deleteExpired();

    assertThat(deliveries.findAll())
        .extracting(WebhookDelivery::getId)
        .containsExactlyInAnyOrder(pending, deliveredLater.getId());
  }

  @Test
  void deletesAnyNumberOfExpiredDeliveries() {
    UUID webhook = webhook("/hook");
    transactions.executeWithoutResult(_ -> {
      for (int i = 0; i <= 2 * WebhookDeliveryCleanup.BATCH_SIZE; i++) {
        WebhookDelivery delivery = queue(webhook);
        delivery.markDelivered(200, now);
        deliveries.save(delivery);
      }
    });

    now = now.plus(Duration.ofDays(31));
    new WebhookDeliveryCleanup(deliveries, transactions, olly, clock).deleteExpired();

    assertThat(deliveries.count()).isZero();
  }

  private void assertDelivered(WebhookDelivery queued) {
    assertThat(history(queued.getWebhookId()))
        .filteredOn(delivery -> delivery.id().equals(queued.getId()))
        .singleElement()
        .satisfies(delivery -> {
          assertThat(delivery.state()).isEqualTo("DELIVERED");
          assertThat(delivery.attempts()).isEqualTo(1);
          assertThat(delivery.lastStatusCode()).isEqualTo(200);
        });
  }

  private List<WebhookDeliverySummary> history(UUID webhook) {
    try (var _ = TenantScope.bind(tenant.getId())) {
      return webhookService.listDeliveries(webhook, PageRequest.of(null, null)).items();
    }
  }

  private boolean isCircuitOpen(UUID webhook) {
    return webhooks.findById(webhook).orElseThrow().isCircuitOpen(now);
  }

  private WebhookDispatcher startDispatcher() {
    TransactionTemplate observed =
        new TransactionTemplate(database) {
          @Override
          public <T> T execute(TransactionCallback<T> action) {
            T result = super.execute(action);
            now = now.plus(slowCommit);
            slowCommit = Duration.ZERO;
            if (result instanceof List<?> claimed && !claimed.isEmpty()) {
              afterClaim.run();
            }
            return result;
          }
        };
    WebhookDispatcher dispatcher =
        new WebhookDispatcher(
            webhooks, deliveries, sender, olly, observed, clock, new SimpleMeterRegistry());
    dispatchers.add(dispatcher);
    dispatcher.start();
    return dispatcher;
  }

  private UUID webhook(String path) {
    try (var _ = TenantScope.bind(tenant.getId())) {
      String url = "http://127.0.0.1:" + receiver.getAddress().getPort() + path;
      return webhookService
          .create(url, "", List.of(CloudEventTypes.SESSION_CREATED))
          .webhook()
          .id();
    }
  }

  private WebhookDelivery queue(UUID webhook) {
    UUID id = Ids.newId();
    return deliveries.save(
        WebhookDelivery.pending(
            id,
            tenant.getId(),
            webhook,
            "event-" + id,
            CloudEventTypes.SESSION_CREATED,
            json.writeValueAsString(Map.of("id", "event-" + id)),
            now));
  }

  /** Answers the path's requests with the status for each request's number, starting at 1. */
  private void respond(String path, IntUnaryOperator statusOfRequest) {
    AtomicInteger requests = new AtomicInteger();
    receiver.createContext(
        path,
        exchange -> {
          paths.add(path);
          received.add(
              json.readTree(exchange.getRequestBody().readAllBytes()).get("id").stringValue());
          exchange.sendResponseHeaders(statusOfRequest.applyAsInt(requests.incrementAndGet()), -1);
          exchange.close();
        });
  }

  private int afterRelease(int status) {
    try {
      released.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    return status;
  }
}
