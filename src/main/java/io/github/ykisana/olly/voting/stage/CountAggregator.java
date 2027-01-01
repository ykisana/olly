package io.github.ykisana.olly.voting.stage;

import io.github.ykisana.olly.voting.ingest.Vote;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/** Counts each participant's latest vote once, so a changed vote moves one count. */
final class CountAggregator implements Aggregator {
  @Override
  public Aggregate start() {
    return new Counts();
  }

  /** Synchronized, so that counts never show someone's vote twice or not at all while it moves. */
  private static final class Counts implements Aggregate {
    private final Map<String, Long> byValue = new HashMap<>();
    private final Map<UUID, Vote> latest = new HashMap<>();

    @Override
    public synchronized boolean apply(Vote vote) {
      Vote previous = latest.put(vote.participantId(), vote);
      if (previous != null && previous.choice().equals(vote.choice())) {
        return false;
      }
      byValue.merge(vote.choice(), 1L, Long::sum);
      if (previous != null) {
        byValue.merge(previous.choice(), -1L, Long::sum);
      }
      return true;
    }

    @Override
    public synchronized Map<String, Long> counts() {
      return new HashMap<>(byValue);
    }

    @Override
    public synchronized Map<UUID, Vote> votes() {
      return Map.copyOf(latest);
    }
  }
}
