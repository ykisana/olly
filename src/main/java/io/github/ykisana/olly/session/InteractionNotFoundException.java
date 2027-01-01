package io.github.ykisana.olly.session;

import java.util.UUID;

public class InteractionNotFoundException extends RuntimeException {

  public InteractionNotFoundException(UUID id) {
    super("Interaction " + id + " was not found.");
  }

  private InteractionNotFoundException(String message) {
    super(message);
  }

  public static InteractionNotFoundException noneOpened(UUID sessionId) {
    return new InteractionNotFoundException(
        "Session " + sessionId + " has no interaction that has been opened.");
  }
}
