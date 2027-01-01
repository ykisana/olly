package io.github.ykisana.olly.realtime.drain;

import io.github.ykisana.olly.OllyProperties;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.UnaryOperator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Sends long-lived connections away when the application stops, each at a random moment within
 * {@code olly.gateway.drain}, so that they don't all reach the other instances at once. It's among
 * the first components to stop, and what connections need stops only once they're gone, or after
 * {@code spring.lifecycle.timeout-per-shutdown-phase}.
 */
@Component
public class ConnectionDrain implements SmartLifecycle {
  private static final Logger logger = LoggerFactory.getLogger(ConnectionDrain.class);

  private final UnaryOperator<Duration> randomDelay;
  private final Duration duration;
  private final Set<Connection> connections = ConcurrentHashMap.newKeySet();
  private boolean running;
  private boolean draining;

  @Autowired
  ConnectionDrain(OllyProperties olly) {
    this(olly.gateway().drain(), ConnectionDrain::upTo);
  }

  ConnectionDrain(Duration duration, UnaryOperator<Duration> randomDelay) {
    this.duration = duration;
    this.randomDelay = randomDelay;
  }

  /**
   * Calls {@code leave}, on a thread of its own, when the connection has to go. That's right away
   * for one that comes while the application is stopping.
   *
   * @param gone completed by the caller once the connection is closed, whoever closed it
   */
  public void register(Runnable leave, CompletableFuture<Void> gone) {
    Connection connection = new Connection(leave, gone);
    synchronized (this) {
      if (draining) {
        connection.leaveAfter(Duration.ZERO);
        return;
      }
      connections.add(connection);
    }
    gone.whenComplete((_, _) -> connections.remove(connection));
  }

  /** Completes when its subscriber has to go. */
  public Mono<Void> departure() {
    return Mono.create(sink -> {
      CompletableFuture<Void> gone = new CompletableFuture<>();
      sink.onDispose(() -> gone.complete(null));
      register(sink::success, gone);
    });
  }

  @Override
  public synchronized void start() {
    running = true;
    draining = false;
  }

  @Override
  public void stop() {
    stop(() -> {});
  }

  @Override
  public void stop(Runnable callback) {
    List<Connection> leaving;
    synchronized (this) {
      running = false;
      draining = true;
      leaving = List.copyOf(connections);
    }
    leaving.forEach(connection -> connection.leaveAfter(randomDelay.apply(duration)));
    CompletableFuture.allOf(
            leaving.stream().map(Connection::gone).toArray(CompletableFuture[]::new))
        .whenComplete((_, _) -> callback.run());
  }

  @Override
  public synchronized boolean isRunning() {
    return running;
  }

  private static Duration upTo(Duration limit) {
    return limit.isZero()
        ? limit
        : Duration.ofNanos(ThreadLocalRandom.current().nextLong(limit.toNanos()));
  }

  private record Connection(Runnable leave, CompletableFuture<Void> gone) {
    void leaveAfter(Duration delay) {
      Thread.ofVirtual()
          .name("connection-drain")
          .start(() -> {
            try {
              Thread.sleep(delay);
              if (!gone.isDone()) {
                leave.run();
              }
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
              logger.warn("Couldn't send a connection away", e);
              gone.complete(null);
            }
          });
    }
  }
}
