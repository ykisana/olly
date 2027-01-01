package io.github.ykisana.olly.voting.ingest;

import java.util.UUID;

/** The vote took so long to store that the result may have been counted without it. */
public class VoteNotConfirmedException extends RuntimeException {

  public VoteNotConfirmedException(UUID interactionId, UUID voteId) {
    super(
        "Interaction "
            + interactionId
            + " closed while vote "
            + voteId
            + " was being stored, so it may not count.");
  }
}
