package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.voting.InteractionResultFinalized;
import io.github.ykisana.olly.voting.ingest.InMemoryVoteLog;
import io.github.ykisana.olly.voting.ingest.Vote;
import io.github.ykisana.olly.voting.stage.Aggregate;
import io.github.ykisana.olly.voting.stage.Recipe;
import io.github.ykisana.olly.voting.stage.Recipes;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.modulith.events.ApplicationModuleListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Counts the in-memory vote log with each kind's {@link Recipe#aggregator()} and publishes a
 * snapshot of every interaction whose counts changed, at most every {@value #PUBLISH_INTERVAL_MS}
 * ms. {@link KafkaStreamsTallyRunner} does the same for the Kafka log.
 */
@ConditionalOnRole(Role.CORE)
@ConditionalOnProperty(
    name = "olly.event-log.type",
    havingValue = "in-memory",
    matchIfMissing = true)
@Component
class LiveTally implements SmartLifecycle {
  private static final Logger logger = LoggerFactory.getLogger(LiveTally.class);
  static final long PUBLISH_INTERVAL_MS = 250;

  private final Map<UUID, Live> tallies = new ConcurrentHashMap<>();
  private final InMemoryVoteLog log;
  private final Recipes recipes;
  private final TallyPublisher publisher;
  private InMemoryVoteLog.Subscription subscription;

  LiveTally(InMemoryVoteLog log, Recipes recipes, TallyPublisher publisher) {
    this.log = log;
    this.recipes = recipes;
    this.publisher = publisher;
  }

  @Override
  public synchronized void start() {
    subscription = log.subscribe(this::count);
  }

  @Override
  public synchronized void stop() {
    if (subscription != null) {
      subscription.close();
      subscription = null;
    }
  }

  @Override
  public synchronized boolean isRunning() {
    return subscription != null;
  }

  @ApplicationModuleListener
  void on(InteractionResultFinalized event) {
    tallies.remove(event.interactionId());
  }

  private void count(Vote vote) {
    tallies
        .computeIfAbsent(
            vote.interactionId(), _ -> new Live(recipes.require(vote.kind()).aggregator().start()))
        .apply(vote);
  }

  @Scheduled(fixedDelay = PUBLISH_INTERVAL_MS)
  void publishChanges() {
    tallies.forEach((interactionId, live) -> live.publishIfChanged(interactionId, publisher));
  }

  /** One interaction's count, plus whether it has changed since its last snapshot. */
  private static final class Live {
    private final Aggregate aggregate;
    private final Set<VoteKey> applied = ConcurrentHashMap.newKeySet();

    /** When the oldest vote that isn't in a published snapshot yet was received. */
    private final AtomicReference<Instant> waitingSince = new AtomicReference<>();

    private long seq = TallySnapshot.OPENED_SEQ;

    Live(Aggregate aggregate) {
      this.aggregate = aggregate;
    }

    void apply(Vote vote) {
      if (applied.add(VoteKey.of(vote)) && aggregate.apply(vote)) {
        waitSince(vote.receivedAt());
      }
    }

    private void waitSince(Instant received) {
      waitingSince.accumulateAndGet(
          received, (oldest, next) -> oldest == null || next.isBefore(oldest) ? next : oldest);
    }

    void publishIfChanged(UUID interactionId, TallyPublisher publisher) {
      Instant since = waitingSince.getAndSet(null);
      if (since != null) {
        try {
          publisher.publishLive(interactionId, ++seq, aggregate.counts(), since);
        } catch (RuntimeException e) {
          waitSince(since);
          logger.warn("Couldn't publish interaction {}'s counts; trying again", interactionId, e);
        }
      }
    }
  }
}
