package io.github.ykisana.olly.session;

import java.util.UUID;

/** An idempotency key isn't a UUID. */
public class InvalidIdempotencyKeyException extends RuntimeException {
  private InvalidIdempotencyKeyException() {
    super("The idempotency key must be a UUID.");
  }

  /** The key, or null without one. An empty key is refused, as the client meant to send one. */
  static UUID requireValid(String idempotencyKey) {
    try {
      return idempotencyKey == null ? null : UUID.fromString(idempotencyKey);
    } catch (IllegalArgumentException _) {
      throw new InvalidIdempotencyKeyException();
    }
  }
}
