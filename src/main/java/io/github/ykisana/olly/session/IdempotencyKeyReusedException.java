package io.github.ykisana.olly.session;

import java.util.UUID;

/** An earlier request with the same idempotency key created something else. */
public class IdempotencyKeyReusedException extends RuntimeException {

  IdempotencyKeyReusedException(UUID idempotencyKey) {
    super("Idempotency key " + idempotencyKey + " was already used for a different request.");
  }
}
