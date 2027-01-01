package io.github.ykisana.olly.voting.ingest;

import java.util.UUID;

/** The vote log no longer has every vote of an interaction, so it can't have an exact result. */
public class VotesLostException extends RuntimeException {

  public VotesLostException(UUID interactionId, String reason) {
    super("The votes of interaction " + interactionId + " are lost: " + reason);
  }
}
