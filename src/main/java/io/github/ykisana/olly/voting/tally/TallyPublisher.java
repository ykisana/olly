package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.github.ykisana.olly.session.InteractionOpened;
import io.github.ykisana.olly.voting.InteractionResultFinalized;
import io.github.ykisana.olly.voting.ingest.VoteWindows;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.modulith.events.ApplicationModuleListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import tools.jackson.databind.json.JsonMapper;

/**
 * Stores tally snapshots for new readers and sends them to current ones. The instance that opens an
 * interaction publishes its first snapshot, the core role its live ones, and the instance that
 * saves its result the last. Its listeners hold no database connection while they publish.
 */
@Component
class TallyPublisher {
  private final VoteWindows windows;
  private final TallyView view;
  private final PubSub pubSub;
  private final JsonMapper json;
  private final Clock clock;
  private final Counter published;
  private final Timer delay;

  TallyPublisher(
      VoteWindows windows,
      TallyView view,
      PubSub pubSub,
      JsonMapper json,
      Clock clock,
      MeterRegistry meters) {
    this.windows = windows;
    this.view = view;
    this.pubSub = pubSub;
    this.json = json;
    this.clock = clock;
    this.published =
        Counter.builder("olly.tally.snapshots")
            .description("Tally snapshots published")
            .register(meters);
    this.delay =
        Timer.builder("olly.tally.delay")
            .description("Time from receiving a vote to publishing live counts with it")
            .publishPercentileHistogram()
            .serviceLevelObjectives(Duration.ofSeconds(1))
            .maximumExpectedValue(Duration.ofMinutes(1))
            .register(meters);
  }

  @ApplicationModuleListener(propagation = Propagation.NOT_SUPPORTED)
  void on(InteractionOpened event) {
    // The event can come late, and zero counts must not replace a finished interaction's.
    if (windows.findOpen(event.tenantId(), event.interactionId()).isPresent()) {
      Map<String, Long> zeros = new HashMap<>();
      event.choices().forEach(choice -> zeros.put(choice, 0L));
      publish(new TallySnapshot(event.interactionId(), TallySnapshot.OPENED_SEQ, zeros));
    }
  }

  @ApplicationModuleListener(propagation = Propagation.NOT_SUPPORTED)
  void on(InteractionResultFinalized event) {
    publish(new TallySnapshot(event.interactionId(), TallySnapshot.FINAL_SEQ, event.counts()));
  }

  /**
   * Publishes live counts, with a zero for each choice that has none.
   *
   * @param since when the oldest vote that they show for the first time was received
   */
  void publishLive(UUID interactionId, long seq, Map<String, Long> counted, Instant since) {
    Map<String, Long> counts = new HashMap<>();
    windows.choices(interactionId).forEach(choice -> counts.put(choice, 0L));
    counts.putAll(counted);
    if (!publish(new TallySnapshot(interactionId, seq, counts))) {
      return;
    }
    // The clock of the instance that received the vote may be ahead.
    Instant now = clock.instant();
    delay.record(since.isBefore(now) ? Duration.between(since, now) : Duration.ZERO);
  }

  /** Publishes the snapshot unless a newer one is stored, and returns whether it did. */
  private boolean publish(TallySnapshot snapshot) {
    if (!view.put(snapshot)) {
      return false;
    }
    pubSub.publish(
        TallySnapshot.channel(snapshot.interactionId()), json.writeValueAsBytes(snapshot));
    published.increment();
    return true;
  }
}
