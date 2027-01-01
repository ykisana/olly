package io.github.ykisana.olly;

import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.data.domain.Limit;

/**
 * Which part of a list to return. Lists are in the order of their ids, which {@link Ids} makes the
 * order their rows were created in, so the cursor is the id of the last row a client has.
 *
 * @param after the previous page's {@code nextCursor}, or null for the first page
 */
public record PageRequest(UUID after, int limit) {
  public static final int DEFAULT_LIMIT = 50;
  public static final int MAX_LIMIT = 100;

  private static final UUID LOWEST = new UUID(0, 0);
  private static final UUID HIGHEST = new UUID(-1, -1);

  public PageRequest {
    if (limit < 1 || limit > MAX_LIMIT) {
      throw new InvalidPageRequestException("Limit must be between 1 and " + MAX_LIMIT + ".");
    }
  }

  /** Reads what a client sent, where null means that it left the argument out. */
  public static PageRequest of(String after, Integer limit) {
    return new PageRequest(
        after == null ? null : parse(after), limit == null ? DEFAULT_LIMIT : limit);
  }

  /** Compares the text too, because Java fills in digits that are missing from an id. */
  private static UUID parse(String cursor) {
    try {
      UUID id = UUID.fromString(cursor);
      if (id.toString().equals(cursor)) {
        return id;
      }
    } catch (IllegalArgumentException _) {
      // Refused below.
    }
    throw new InvalidPageRequestException("The cursor is not one that Olly returned.");
  }

  /** The id that every row of an oldest-first list has to be above. */
  public UUID above() {
    return after == null ? LOWEST : after;
  }

  /** The id that every row of a newest-first list has to be below. */
  public UUID below() {
    return after == null ? HIGHEST : after;
  }

  /** One row more than the page has, to know whether another page follows. */
  public Limit rows() {
    return Limit.of(limit + 1);
  }

  /** Makes the page from what a query found with {@link #rows()}. */
  public <T> Page<T> page(List<T> found, Function<T, UUID> id) {
    if (found.size() <= limit) {
      return new Page<>(found, null);
    }
    List<T> items = List.copyOf(found.subList(0, limit));
    return new Page<>(items, id.apply(items.getLast()).toString());
  }
}
