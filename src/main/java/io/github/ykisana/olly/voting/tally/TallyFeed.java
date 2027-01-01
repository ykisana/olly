package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import tools.jackson.databind.json.JsonMapper;

/**
 * Follows one interaction's snapshots as they're published. All of its viewers on this instance
 * share one subscription. Every feed completes when the application stops, so open streams don't
 * hold up a graceful shutdown.
 */
@Component
class TallyFeed implements SmartLifecycle {
  private static final Logger logger = LoggerFactory.getLogger(TallyFeed.class);

  /** How often the stored snapshot is read again, in case a published one got lost. */
  static final Duration CHECK_INTERVAL = Duration.ofSeconds(5);

  private final Map<UUID, Audience> audiences = new ConcurrentHashMap<>();

  private volatile Sinks.Empty<Void> stopped = Sinks.empty();
  private volatile boolean running;
  private final PubSub pubSub;
  private final TallyView view;
  private final JsonMapper json;
  private final Scheduler scheduler;
  private final AtomicInteger viewers = new AtomicInteger();
  private final Counter connected;
  private final Counter skipped;

  @Autowired
  TallyFeed(PubSub pubSub, TallyView view, JsonMapper json, MeterRegistry meters) {
    this(pubSub, view, json, meters, Schedulers.boundedElastic());
  }

  TallyFeed(
      PubSub pubSub, TallyView view, JsonMapper json, MeterRegistry meters, Scheduler scheduler) {
    this.pubSub = pubSub;
    this.view = view;
    this.json = json;
    this.scheduler = scheduler;
    Gauge.builder("olly.tally.viewers", viewers, AtomicInteger::get)
        .description("Open streams of live counts")
        .register(meters);
    this.connected =
        Counter.builder("olly.tally.viewers.connected")
            .description("Streams of live counts opened")
            .register(meters);
    this.skipped =
        Counter.builder("olly.tally.snapshots.skipped")
            .description("Tally snapshots that a newer one replaced before they were sent")
            .register(meters);
  }

  /**
   * Emits the stored snapshot, if any, then each newer one. Snapshots are never emitted out of
   * order, and a subscriber that falls behind gets only the newest one waiting, not a backlog.
   */
  Flux<TallySnapshot> follow(UUID interactionId) {
    return Flux.defer(() -> {
      Sinks.Empty<Void> untilStopped = stopped;
      return Flux.<TallySnapshot>create(
              sink -> {
                Consumer<TallySnapshot> ifNewer = ifNewer(sink);
                join(interactionId, ifNewer);
                connected.increment();
                viewers.incrementAndGet();
                sink.onDispose(() -> {
                  viewers.decrementAndGet();
                  leave(interactionId, ifNewer);
                });
                view.latest(interactionId).ifPresent(ifNewer);
              },
              FluxSink.OverflowStrategy.LATEST)
          .doOnDiscard(TallySnapshot.class, _ -> skipped.increment())
          .takeUntilOther(untilStopped.asMono());
    });
  }

  private void join(UUID interactionId, Consumer<TallySnapshot> viewer) {
    audiences.compute(
        interactionId,
        (_, existing) -> {
          Audience audience = existing != null ? existing : new Audience(interactionId);
          audience.viewers.add(viewer);
          return audience;
        });
  }

  private void leave(UUID interactionId, Consumer<TallySnapshot> viewer) {
    audiences.computeIfPresent(
        interactionId,
        (_, audience) -> {
          audience.viewers.remove(viewer);
          if (!audience.viewers.isEmpty()) {
            return audience;
          }
          audience.close();
          return null;
        });
  }

  /** Drops older snapshots before the sink, where one could replace a newer one still waiting. */
  private static Consumer<TallySnapshot> ifNewer(FluxSink<TallySnapshot> sink) {
    AtomicLong newest = new AtomicLong();
    return snapshot -> {
      synchronized (newest) {
        if (snapshot.seq() > newest.get()) {
          newest.set(snapshot.seq());
          sink.next(snapshot);
        }
      }
    };
  }

  /**
   * All viewers of one interaction on this instance. Snapshots are handed to them on a thread of
   * their own, so a big audience holds up neither the others nor {@link PubSub}. If that takes
   * longer than the next snapshots need to come, only the newest one waits.
   */
  private final class Audience {
    private final UUID interactionId;
    private final Set<Consumer<TallySnapshot>> viewers = ConcurrentHashMap.newKeySet();
    private final AtomicReference<TallySnapshot> waiting = new AtomicReference<>();
    private final Scheduler.Worker worker = scheduler.createWorker();
    private final PubSub.Subscription subscription;

    Audience(UUID interactionId) {
      this.interactionId = interactionId;
      try {
        subscription =
            pubSub.subscribe(
                TallySnapshot.channel(interactionId),
                payload -> offer(json.readValue(payload, TallySnapshot.class)));
      } catch (RuntimeException e) {
        worker.dispose();
        throw e;
      }
      worker.schedulePeriodically(
          this::check, CHECK_INTERVAL.toMillis(), CHECK_INTERVAL.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void check() {
      try {
        view.latest(interactionId).ifPresent(this::offer);
      } catch (RuntimeException e) {
        logger.debug("Couldn't check interaction {}'s counts; trying again", interactionId, e);
      }
    }

    private void offer(TallySnapshot snapshot) {
      TallySnapshot replaced =
          waiting.getAndAccumulate(
              snapshot,
              (older, newer) -> older == null || newer.seq() > older.seq() ? newer : older);
      if (replaced != null) {
        if (replaced.seq() != snapshot.seq()) {
          skipped.increment();
        }
        return;
      }
      try {
        worker.schedule(this::showNewest);
      } catch (RejectedExecutionException e) {
        // The last viewer has just left.
      }
    }

    private void showNewest() {
      TallySnapshot newest = waiting.getAndSet(null);
      for (Consumer<TallySnapshot> viewer : viewers) {
        try {
          viewer.accept(newest);
        } catch (RuntimeException e) {
          logger.warn("Couldn't show interaction {}'s counts to a viewer", interactionId, e);
        }
      }
    }

    void close() {
      worker.dispose();
      subscription.close();
    }
  }

  @Override
  public synchronized void start() {
    if (!running) {
      stopped = Sinks.empty();
      running = true;
    }
  }

  @Override
  public synchronized void stop() {
    running = false;
    stopped.tryEmitEmpty();
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  /** Stops after connections were sent away, because an ended subscription isn't started again. */
  @Override
  public int getPhase() {
    return DEFAULT_PHASE - 1;
  }
}
