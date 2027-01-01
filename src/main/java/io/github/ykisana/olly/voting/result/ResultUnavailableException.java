package io.github.ykisana.olly.voting.result;

import java.util.UUID;

/** The interaction closed but will never have a result, because some of its votes were lost. */
public class ResultUnavailableException extends RuntimeException {

  public ResultUnavailableException(UUID interactionId) {
    super("Interaction " + interactionId + " has no result because some of its votes were lost.");
  }
}
