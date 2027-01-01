package io.github.ykisana.olly.integration;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Deletes webhook deliveries that finished longer ago than the operator wants to keep them. */
@ConditionalOnRole(Role.CORE)
@ConditionalOnProperty("olly.integration.delivery-retention")
@Component
class WebhookDeliveryCleanup {
  static final int BATCH_SIZE = 1_000;

  private final WebhookDeliveryRepository deliveries;
  private final TransactionTemplate transactions;
  private final Duration retention;
  private final Clock clock;

  WebhookDeliveryCleanup(
      WebhookDeliveryRepository deliveries,
      TransactionTemplate transactions,
      OllyProperties olly,
      Clock clock) {
    this.deliveries = deliveries;
    this.transactions = transactions;
    this.retention = olly.integration().deliveryRetention();
    this.clock = clock;
  }

  /** A cron task gets its own thread, while one with a fixed delay would hold up the others. */
  @Scheduled(cron = "0 */10 * * * *")
  void deleteExpired() {
    Instant finishedBefore = clock.instant().minus(retention);
    int deleted;
    do {
      deleted = deleteBatch(finishedBefore);
    } while (deleted == BATCH_SIZE);
  }

  private int deleteBatch(Instant finishedBefore) {
    return transactions.execute(_ -> {
      List<UUID> expired = deliveries.lockFinished(finishedBefore, BATCH_SIZE);
      deliveries.deleteAllById(expired);
      return expired.size();
    });
  }
}
