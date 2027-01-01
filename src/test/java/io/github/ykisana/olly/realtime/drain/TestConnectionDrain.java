package io.github.ykisana.olly.realtime.drain;

import java.time.Duration;

public final class TestConnectionDrain {
  private TestConnectionDrain() {}

  /** Sends everyone away at once. */
  public static ConnectionDrain immediate() {
    return new ConnectionDrain(Duration.ZERO, delay -> delay);
  }
}
