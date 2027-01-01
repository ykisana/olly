package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.voting.InteractionResultFinalized;
import io.github.ykisana.olly.voting.ingest.VoteLog;
import io.github.ykisana.olly.voting.ingest.VoteWindow;
import io.github.ykisana.olly.voting.ingest.VoteWindows;
import io.github.ykisana.olly.voting.ingest.VotesLostException;
import io.github.ykisana.olly.voting.leaderboard.LeaderboardService;
import io.github.ykisana.olly.voting.result.InteractionResult;
import io.github.ykisana.olly.voting.result.ResultService;
import io.github.ykisana.olly.voting.stage.Aggregate;
import io.github.ykisana.olly.voting.stage.Outcome;
import io.github.ykisana.olly.voting.stage.Recipe;
import io.github.ykisana.olly.voting.stage.Recipes;
import io.github.ykisana.olly.voting.stage.ResolutionContext;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Makes closed interactions' results final once votes received before the close have had the grace
 * period to be stored. It counts the vote log from where the interaction opened, resolves the
 * counts with the kind's {@link Recipe#resolver()}, awards points with {@link Recipe#scorer()} and
 * saves it all in one transaction. Any core instance can take a due interaction, and another takes
 * it over if that one stops.
 */
@ConditionalOnRole(Role.CORE)
@Component
class ResultFinalizer implements SmartLifecycle {
  private static final Logger logger = LoggerFactory.getLogger(ResultFinalizer.class);
  private static final int WORKERS = 2;
  private static final Duration POLL_INTERVAL = Duration.ofMillis(250);
  private static final Duration RETRY_DELAY = Duration.ofSeconds(2);
  private static final Duration STOP_TIMEOUT = Duration.ofSeconds(10);

  private final VoteWindows windows;
  private final VoteLog log;
  private final Recipes recipes;
  private final ResultService results;
  private final LeaderboardService leaderboard;
  private final ApplicationEventPublisher events;
  private final TransactionTemplate transactions;
  private volatile boolean running;
  private ExecutorService workers;

  ResultFinalizer(
      VoteWindows windows,
      VoteLog log,
      Recipes recipes,
      ResultService results,
      LeaderboardService leaderboard,
      ApplicationEventPublisher events,
      TransactionTemplate transactions) {
    this.windows = windows;
    this.log = log;
    this.recipes = recipes;
    this.results = results;
    this.leaderboard = leaderboard;
    this.events = events;
    this.transactions = transactions;
  }

  @Override
  public synchronized void start() {
    running = true;
    workers =
        Executors.newFixedThreadPool(
            WORKERS, Thread.ofVirtual().name("result-finalizer-", 0).factory());
    for (int i = 0; i < WORKERS; i++) {
      workers.execute(this::work);
    }
  }

  @Override
  public synchronized void stop() {
    if (!running) {
      return;
    }
    running = false;
    workers.shutdown();
    try {
      if (!workers.awaitTermination(STOP_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
        workers.shutdownNow();
        workers.awaitTermination(STOP_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
      }
    } catch (InterruptedException e) {
      workers.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  private void work() {
    while (running) {
      try {
        if (!finalizeNext()) {
          Thread.sleep(POLL_INTERVAL);
        }
      } catch (InterruptedException e) {
        return;
      }
    }
  }

  /** Finalizes the interaction that has been due longest, and returns whether it did. */
  private boolean finalizeNext() {
    AtomicReference<UUID> taken = new AtomicReference<>();
    try {
      transactions.executeWithoutResult(_ ->
          windows
              .takeDue()
              .ifPresent(window -> {
                taken.set(window.getInteractionId());
                finalizeResult(window);
              }));
      if (taken.get() == null) {
        return false;
      }
      log.release(taken.get());
      return true;
    } catch (RuntimeException e) {
      retryLater(taken.get(), e);
      return false;
    }
  }

  private void retryLater(UUID interactionId, RuntimeException cause) {
    if (!running) {
      return;
    }
    if (interactionId == null) {
      logger.warn("Couldn't look for results that are due; trying again", cause);
      return;
    }
    logger.warn(
        "Couldn't finalize interaction {}; trying again in {}", interactionId, RETRY_DELAY, cause);
    try {
      windows.postpone(interactionId, RETRY_DELAY);
    } catch (RuntimeException e) {
      logger.warn("Couldn't postpone interaction {}", interactionId, e);
    }
  }

  private void finalizeResult(VoteWindow window) {
    Recipe recipe = recipes.require(window.getKind());
    Aggregate counted;
    try {
      counted = count(window, recipe);
    } catch (VotesLostException e) {
      logger.warn("Interaction {} gets no result", window.getInteractionId(), e);
      windows.giveUp(window);
      return;
    }
    Map<String, Long> counts = new HashMap<>();
    windows.choices(window).forEach(choice -> counts.put(choice, 0L));
    counts.putAll(counted.counts());
    ResolutionContext context =
        new ResolutionContext(
            window.getOpenedAt(), window.getClosedAt(), window.getCorrectChoice());
    Outcome outcome = recipe.resolver().resolve(counts, context);
    Map<UUID, Long> points = recipe.scorer().score(counted.votes(), outcome, context);

    InteractionResult saved =
        results.record(window.getInteractionId(), window.getTenantId(), counts, outcome);
    leaderboard.award(window.getSessionId(), window.getTenantId(), points);
    windows.finish(window);
    events.publishEvent(
        new InteractionResultFinalized(
            window.getInteractionId(),
            window.getSessionId(),
            window.getTenantId(),
            counts,
            outcome.winners(),
            points,
            saved.finalizedAt()));
  }

  /**
   * Counts the votes received at or before the close, in the order they were stored. Retries are
   * left out only after late votes are, because a retry received after the close may have been
   * stored before the original.
   */
  private Aggregate count(VoteWindow window, Recipe recipe) {
    Aggregate aggregate = recipe.aggregator().start();
    Set<VoteKey> counted = new HashSet<>();
    log.replay(
        window.getInteractionId(),
        window.getLogStart(),
        vote -> {
          if (!vote.receivedAt().isAfter(window.getClosedAt()) && counted.add(VoteKey.of(vote))) {
            aggregate.apply(vote);
          }
        });
    return aggregate;
  }
}
