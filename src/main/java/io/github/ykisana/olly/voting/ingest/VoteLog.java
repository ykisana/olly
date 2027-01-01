package io.github.ykisana.olly.voting.ingest;

import java.util.UUID;
import java.util.function.Consumer;

/**
 * Log of accepted votes. It keeps each interaction's votes, and each participant's in the order
 * they were appended, until the interaction's result is saved.
 */
public interface VoteLog {
  /**
   * Starts keeping the interaction's votes, before it accepts any.
   *
   * @return where its votes start, for {@link #replay}
   */
  String open(UUID interactionId);

  /** Appends the vote; once this returns, {@link #replay} includes it. */
  void append(Vote vote);

  /**
   * Hands over every vote appended to the interaction so far.
   *
   * @param start what {@link #open} returned for the interaction
   * @throws VotesLostException if the log no longer has all of them
   */
  void replay(UUID interactionId, String start, Consumer<Vote> votes);

  /** Lets go of the interaction's votes, once its result is saved. */
  void release(UUID interactionId);
}
