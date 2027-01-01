package io.github.ykisana.olly;

import org.springframework.modulith.events.FailedEventPublications;
import org.springframework.modulith.events.ResubmissionOptions;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Hands events to their listeners again after a listener failed or its instance stopped. Any
 * instance can do it for any other, so every {@code ApplicationModuleListener} must be safe to run
 * twice.
 */
@Component
class EventResubmitter {
  private static final long INTERVAL_MS = 5_000;

  private final FailedEventPublications failed;

  EventResubmitter(FailedEventPublications failed) {
    this.failed = failed;
  }

  @Scheduled(fixedDelay = INTERVAL_MS)
  void resubmitFailed() {
    failed.resubmit(ResubmissionOptions.defaults());
  }
}
