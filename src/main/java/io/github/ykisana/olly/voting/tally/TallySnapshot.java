package io.github.ykisana.olly.voting.tally;

import java.util.Map;
import java.util.UUID;

/**
 * Full counts for one interaction at one moment. Clients keep the snapshot with the highest seq, so
 * a lost or reordered message is harmless.
 */
public record TallySnapshot(UUID interactionId, long seq, Map<String, Long> counts) {
  /** The seq of the zero counts published when an interaction opens; live counts go on from it. */
  static final long OPENED_SEQ = 1;

  /** The seq of a result's snapshot: the highest one GraphQL's Int can carry. */
  static final long FINAL_SEQ = Integer.MAX_VALUE;

  public TallySnapshot {
    counts = Map.copyOf(counts);
  }

  /** The pub/sub channel an interaction's snapshots are published on. */
  public static String channel(UUID interactionId) {
    return "interactions/" + interactionId + "/tally";
  }
}
