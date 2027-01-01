package io.github.ykisana.olly;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.kafka.common.errors.RetriableException;

/** Waits for Kafka, telling failures that may pass from ones that won't. */
public final class KafkaCalls {
  private KafkaCalls() {}

  /**
   * @param action what the call does, such as "append vote 1"
   * @throws DependencyUnavailableException if the call failed but may work soon
   */
  public static <T> T get(Future<T> future, String action) {
    try {
      return future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted: couldn't " + action, e);
    } catch (ExecutionException e) {
      String message = "Couldn't " + action;
      throw e.getCause() instanceof RetriableException
          ? new DependencyUnavailableException(message, e.getCause())
          : new IllegalStateException(message, e.getCause());
    }
  }
}
