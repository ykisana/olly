package io.github.ykisana.olly;

import java.util.List;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * Part of a list. Clients pass {@code nextCursor} back as it is to get the part after it, and it's
 * null on the last one.
 */
public record Page<T>(List<T> items, @Nullable String nextCursor) {
  public <R> Page<R> map(Function<T, R> mapper) {
    return new Page<>(items.stream().map(mapper).toList(), nextCursor);
  }
}
