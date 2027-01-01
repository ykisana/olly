package io.github.ykisana.olly.integration;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.OllyProperties.IntegrationSettings;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Sends due webhook deliveries. An instance claims a delivery by moving its next attempt past the
 * time that sending can take, so no other instance sends it meanwhile, and any of them sends it
 * again if this one stops. Destinations are checked against SSRF right before connecting, failures
 * are retried with exponential backoff, and repeated ones open the webhook's circuit breaker.
 */
@ConditionalOnRole(Role.CORE)
@Component
class WebhookDispatcher implements SmartLifecycle {
  private static final Logger logger = LoggerFactory.getLogger(WebhookDispatcher.class);
  static final int MAX_SENDS = 50;
  static final int MAX_SENDS_PER_WEBHOOK = 10;

  /** Longer than sending and saving the outcome can take. */
  static final Duration LEASE = Duration.ofSeconds(30);

  private static final Duration POLL_INTERVAL = Duration.ofMillis(200);
  private static final Duration STOP_TIMEOUT = Duration.ofSeconds(15);

  /** Keeps the list of busy webhooks from being empty, which SQL doesn't allow. */
  private static final UUID NO_WEBHOOK = new UUID(0, 0);

  private final WebhookRepository webhooks;
  private final WebhookDeliveryRepository deliveries;
  private final WebhookSender sender;
  private final IntegrationSettings settings;
  private final TransactionTemplate transactions;
  private final Clock clock;
  private final MeterRegistry meters;
  private final Counter deliveredCount;
  private final Counter retriedCount;
  private final Counter failedCount;
  private final Counter circuitOpenCount;
  private final Counter blockedCount;
  private final Timer deliveryDuration;

  /** How many deliveries this instance is sending to each webhook. */
  private final Map<UUID, Integer> sending = new ConcurrentHashMap<>();

  private volatile boolean running;
  private ExecutorService sends;
  private Thread poller;

  WebhookDispatcher(
      WebhookRepository webhooks,
      WebhookDeliveryRepository deliveries,
      WebhookSender sender,
      OllyProperties olly,
      TransactionTemplate transactions,
      Clock clock,
      MeterRegistry meters) {
    this.webhooks = webhooks;
    this.deliveries = deliveries;
    this.sender = sender;
    this.settings = olly.integration();
    this.transactions = transactions;
    this.clock = clock;
    this.meters = meters;
    this.deliveredCount = outcomeCounter(meters, "delivered");
    this.retriedCount = outcomeCounter(meters, "retried");
    this.failedCount = outcomeCounter(meters, "failed");
    this.circuitOpenCount = outcomeCounter(meters, "circuit_open");
    this.blockedCount = outcomeCounter(meters, "blocked");
    this.deliveryDuration =
        Timer.builder("olly.webhooks.delivery.duration")
            .description("Outbound webhook HTTP request duration")
            .register(meters);
  }

  private static Counter outcomeCounter(MeterRegistry meters, String outcome) {
    return Counter.builder("olly.webhooks.deliveries")
        .description("Webhook delivery outcomes")
        .tag("outcome", outcome)
        .register(meters);
  }

  @Override
  public synchronized void start() {
    running = true;
    sends = Executors.newVirtualThreadPerTaskExecutor();
    poller = Thread.ofVirtual().name("webhook-dispatcher").start(this::poll);
  }

  /** Lets requests that are already being sent finish, so they aren't repeated. */
  @Override
  public synchronized void stop() {
    if (!running) {
      return;
    }
    running = false;
    try {
      poller.join(STOP_TIMEOUT);
      sends.shutdown();
      if (!sends.awaitTermination(STOP_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
        sends.shutdownNow();
      }
    } catch (InterruptedException e) {
      sends.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  private void poll() {
    Set<UUID> atLimit = new HashSet<>();
    while (running) {
      try {
        List<WebhookDelivery> claimed = claimDue(atLimit);
        for (WebhookDelivery delivery : claimed) {
          sending.merge(delivery.getWebhookId(), 1, Integer::sum);
          sends.execute(() -> send(delivery));
        }
        // Webhooks that reached their limit wait until nothing is due for the others.
        if (claimed.isEmpty()) {
          atLimit.clear();
          Thread.sleep(POLL_INTERVAL);
        }
      } catch (InterruptedException e) {
        return;
      } catch (RuntimeException e) {
        logger.warn("Couldn't look for due webhook deliveries; trying again", e);
        LockSupport.parkNanos(POLL_INTERVAL.toNanos());
      }
    }
  }

  /** Claims due deliveries of webhooks that aren't at their limit, and adds those that are. */
  private List<WebhookDelivery> claimDue(Set<UUID> atLimit) {
    Map<UUID, Integer> slots = new HashMap<>(sending);
    int free = MAX_SENDS - slots.values().stream().mapToInt(Integer::intValue).sum();
    if (free == 0) {
      return List.of();
    }
    atLimit.add(NO_WEBHOOK);
    slots.forEach((webhookId, count) -> {
      if (count == MAX_SENDS_PER_WEBHOOK) {
        atLimit.add(webhookId);
      }
    });
    return transactions.execute(_ -> {
      List<WebhookDelivery> locked = deliveries.lockDue(clock.instant(), atLimit, free);
      Instant leaseEnd = clock.instant().plus(LEASE);
      List<WebhookDelivery> claimed = new ArrayList<>();
      for (WebhookDelivery due : locked) {
        if (slots.merge(due.getWebhookId(), 1, Integer::sum) > MAX_SENDS_PER_WEBHOOK) {
          atLimit.add(due.getWebhookId());
        } else {
          due.lease(leaseEnd);
          claimed.add(deliveries.save(due));
        }
      }
      return claimed;
    });
  }

  private void send(WebhookDelivery delivery) {
    try {
      Webhook webhook = webhooks.findById(delivery.getWebhookId()).orElse(null);
      // Deleting a webhook deletes its deliveries.
      if (webhook != null) {
        send(delivery, webhook);
      }
    } catch (OptimisticLockingFailureException e) {
      logger.warn("Webhook delivery {} took too long and was sent again", delivery.getId());
    } catch (RuntimeException e) {
      logger.warn(
          "Couldn't save the outcome of webhook delivery {}; it will be sent again",
          delivery.getId(),
          e);
    } finally {
      sending.computeIfPresent(
          delivery.getWebhookId(), (_, count) -> count == 1 ? null : count - 1);
    }
  }

  private void send(WebhookDelivery delivery, Webhook webhook) {
    Instant now = clock.instant();
    if (!webhook.isEnabled()) {
      delivery.markFailedWithoutAttempt("Webhook is disabled", now);
      deliveries.save(delivery);
      failedCount.increment();
      return;
    }
    if (webhook.isCircuitOpen(now)) {
      delivery.defer(webhook.getCircuitOpenUntil(), "Webhook circuit breaker is open");
      deliveries.save(delivery);
      circuitOpenCount.increment();
      return;
    }
    if (now.plus(WebhookSender.REQUEST_TIMEOUT).isAfter(delivery.getNextAttemptAt())) {
      // Another instance could claim it before this one is done.
      return;
    }

    byte[] body = delivery.getPayload().getBytes(StandardCharsets.UTF_8);
    String signature = WebhookSigner.sign(webhook.getSigningSecret(), now, body);
    Map<String, String> headers =
        Map.of(
            "User-Agent",
            "Olly-Webhooks/1.0",
            WebhookSigner.WEBHOOK_ID_HEADER,
            webhook.getId().toString(),
            WebhookSigner.TIMESTAMP_HEADER,
            Long.toString(now.getEpochSecond()),
            WebhookSigner.SIGNATURE_HEADER,
            signature);

    Integer status = null;
    String error;
    Timer.Sample sample = Timer.start(meters);
    try {
      status = sender.post(webhook.getUrl(), headers, body);
      error = errorFor(status);
    } catch (InvalidWebhookUrlException e) {
      blockedCount.increment();
      error = "Blocked by URL validation: " + e.getMessage();
    } catch (IOException | RuntimeException e) {
      if (Thread.currentThread().isInterrupted()) {
        // This instance is stopping, and another one sends it again.
        return;
      }
      error = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
    } finally {
      sample.stop(deliveryDuration);
    }
    saveOutcome(delivery, webhook, now, status, error);
  }

  private static String errorFor(int status) {
    if (status >= 200 && status < 300) {
      return null;
    }
    return status >= 300 && status < 400
        ? "Redirect responses are not followed (HTTP " + status + ")"
        : "Receiver returned HTTP " + status;
  }

  /**
   * Saves how the attempt went, unless another instance has claimed the delivery meanwhile.
   *
   * @param sentTo the webhook as it was when the attempt started
   * @param error what went wrong, or null if the receiver accepted the delivery
   */
  private void saveOutcome(
      WebhookDelivery delivery, Webhook sentTo, Instant startedAt, Integer status, String error) {
    Boolean saved =
        transactions.execute(_ -> {
          // Locked before the delivery, like when a webhook is deleted.
          Webhook webhook = webhooks.lockById(sentTo.getId()).orElse(null);
          if (webhook == null) {
            return false;
          }
          Instant now = clock.instant();
          if (error == null) {
            delivery.markDelivered(status, now);
          } else {
            delivery.recordAttemptFailure(
                status,
                error,
                settings.maxDeliveryAttempts(),
                now,
                now.plus(backoffDelay(delivery.getAttempts() + 1)));
          }
          deliveries.save(delivery);
          if (webhook.isEnabled()
              && webhook.getUrl().equals(sentTo.getUrl())
              && !webhook.isCircuitOpen(startedAt)) {
            updateCircuit(webhook, error == null, now);
          }
          return true;
        });
    if (!Boolean.TRUE.equals(saved)) {
      return;
    }
    switch (delivery.getState()) {
      case DELIVERED -> deliveredCount.increment();
      case FAILED -> failedCount.increment();
      case PENDING -> retriedCount.increment();
    }
  }

  private void updateCircuit(Webhook webhook, boolean delivered, Instant now) {
    if (!delivered) {
      webhook.recordFailure(
          settings.circuitFailureThreshold(), now.plus(settings.circuitCooldown()));
      webhooks.save(webhook);
    } else if (webhook.getConsecutiveFailures() > 0) {
      webhook.recordSuccess();
      webhooks.save(webhook);
    }
  }

  Duration backoffDelay(int attemptNumber) {
    int shift = Math.min(2 * Math.max(attemptNumber - 1, 0), 16);
    return settings.retryBaseDelay().multipliedBy(1L << shift);
  }
}
