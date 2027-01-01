package io.github.ykisana.olly.realtime.drain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class ConnectionDrainTests {
  private final AtomicBoolean stopped = new AtomicBoolean();

  @Test
  void sendsEachConnectionAwayAtItsOwnMomentAndWaitsForAllOfThem() {
    Duration hour = Duration.ofHours(1);
    Iterator<Duration> delays = List.of(Duration.ZERO, hour).iterator();
    ConnectionDrain drain = new ConnectionDrain(hour, _ -> delays.next());
    drain.start();
    List<Connection> connections = List.of(new Connection(drain), new Connection(drain));

    drain.stop(() -> stopped.set(true));

    await().until(() -> connections.stream().anyMatch(Connection::isSentAway));
    assertThat(connections).filteredOn(Connection::isSentAway).hasSize(1);
    connections.stream().filter(Connection::isSentAway).forEach(Connection::close);
    assertThat(stopped).isFalse();
    connections.forEach(Connection::close);
    assertThat(stopped).isTrue();
  }

  @Test
  void sendsNewcomersAwayAtOnceUntilItStartsAgain() {
    ConnectionDrain drain = new ConnectionDrain(Duration.ofHours(1), longest -> longest);
    drain.start();
    drain.stop(() -> stopped.set(true));

    Connection newcomer = new Connection(drain);

    await().until(newcomer::isSentAway);
    drain.start();
    Connection next = new Connection(drain);
    drain.stop(() -> {});
    assertThat(next.isSentAway()).isFalse();
  }

  @Test
  void doesNotWaitForAConnectionThatCannotBeSentAway() {
    ConnectionDrain drain = TestConnectionDrain.immediate();
    drain.start();
    drain.register(
        () -> {
          throw new IllegalStateException("broken");
        },
        new CompletableFuture<>());

    drain.stop(() -> stopped.set(true));

    await().untilTrue(stopped);
  }

  @Test
  void aDepartureThatNobodyWaitsForAnymoreHoldsNothingUp() {
    ConnectionDrain drain = new ConnectionDrain(Duration.ofHours(1), longest -> longest);
    drain.start();
    drain.departure().subscribe().dispose();

    drain.stop(() -> stopped.set(true));

    assertThat(stopped).isTrue();
  }

  private static final class Connection {
    private final AtomicBoolean sentAway = new AtomicBoolean();
    private final CompletableFuture<Void> gone = new CompletableFuture<>();

    Connection(ConnectionDrain drain) {
      drain.register(() -> sentAway.set(true), gone);
    }

    boolean isSentAway() {
      return sentAway.get();
    }

    void close() {
      gone.complete(null);
    }
  }
}
