package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.voting.ingest.Vote;
import java.util.UUID;

/**
 * Identifies a vote and its retries within an interaction. Clients choose vote ids, so two
 * participants may share one.
 */
record VoteKey(UUID participantId, UUID voteId) {
  static VoteKey of(Vote vote) {
    return new VoteKey(vote.participantId(), vote.voteId());
  }
}
