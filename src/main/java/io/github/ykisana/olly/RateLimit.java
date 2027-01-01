package io.github.ykisana.olly;

import io.github.bucket4j.Bucket;
import java.time.Duration;

/** How the rates in {@code olly.limits} are applied. */
public final class RateLimit {
  /** How many seconds' worth may come at once. */
  private static final int BURST_SECONDS = 4;

  private RateLimit() {}

  /** A full bucket to take one token from for each request. */
  public static Bucket bucket(int perSecond) {
    return Bucket.builder()
        .addLimit(limit ->
            limit
                .capacity((long) perSecond * BURST_SECONDS)
                .refillGreedy(perSecond, Duration.ofSeconds(1)))
        .build();
  }
}
