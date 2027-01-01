package io.github.ykisana.olly;

import java.time.Duration;

/**
 * A service Olly depends on, such as PostgreSQL, Kafka or Valkey, can't answer now but may soon. If
 * it was asked to store something, it may have.
 */
public class DependencyUnavailableException extends RuntimeException {
  /** What clients are told. */
  public static final String ADVICE =
      "Olly can't reach a service it depends on right now. Try again soon.";

  public static final Duration RETRY_AFTER = Duration.ofSeconds(5);

  public DependencyUnavailableException(String message, Throwable cause) {
    super(message, cause);
  }
}
