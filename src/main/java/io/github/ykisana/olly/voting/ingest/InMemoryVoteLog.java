package io.github.ykisana.olly.voting.ingest;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** {@link VoteLog} for a single instance. Votes are lost when it stops. */
public final class InMemoryVoteLog implements VoteLog {
  private static final Logger logger = LoggerFactory.getLogger(InMemoryVoteLog.class);

  private final Map<UUID, List<Vote>> votes = new ConcurrentHashMap<>();
  private final Set<Consumer<Vote>> consumers = new CopyOnWriteArraySet<>();

  @Override
  public String open(UUID interactionId) {
    votes.putIfAbsent(interactionId, new ArrayList<>());
    return "";
  }

  /**
   * @throws InteractionNotOpenException if this instance didn't open the interaction, or its result
   *     is already saved
   */
  @Override
  public void append(Vote vote) {
    List<Vote> kept = votes.get(vote.interactionId());
    if (kept == null) {
      throw new InteractionNotOpenException(vote.interactionId());
    }
    // Holding the lock while delivering keeps subscribers in the same order as the kept votes.
    synchronized (kept) {
      kept.add(vote);
      consumers.forEach(consumer -> deliver(vote, consumer));
    }
  }

  @Override
  public void replay(UUID interactionId, String start, Consumer<Vote> consumer) {
    List<Vote> kept = votes.get(interactionId);
    if (kept == null) {
      throw new VotesLostException(interactionId, "this instance didn't open it.");
    }
    synchronized (kept) {
      kept.forEach(consumer);
    }
  }

  @Override
  public void release(UUID interactionId) {
    votes.remove(interactionId);
  }

  /**
   * Delivers votes appended from now on to the consumer until the subscription is closed. A
   * consumer that throws doesn't stop delivery to the others.
   */
  public Subscription subscribe(Consumer<Vote> consumer) {
    consumers.add(consumer);
    return () -> consumers.remove(consumer);
  }

  private static void deliver(Vote vote, Consumer<Vote> consumer) {
    try {
      consumer.accept(vote);
    } catch (RuntimeException e) {
      logger.warn("Consumer of vote {} failed", vote.voteId(), e);
    }
  }

  /** Stops delivery to one consumer. */
  public interface Subscription extends AutoCloseable {
    @Override
    void close();
  }
}
