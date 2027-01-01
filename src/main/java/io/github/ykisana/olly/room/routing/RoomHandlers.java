package io.github.ykisana.olly.room.routing;

import io.github.ykisana.olly.DependencyUnavailableException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The handlers subscribed to a {@link RoomRouter}. */
final class RoomHandlers {
  private static final Logger logger = LoggerFactory.getLogger(RoomHandlers.class);

  private final List<BiConsumer<UUID, byte[]>> handlers = new CopyOnWriteArrayList<>();

  void add(BiConsumer<UUID, byte[]> handler) {
    handlers.add(handler);
  }

  void remove(BiConsumer<UUID, byte[]> handler) {
    handlers.remove(handler);
  }

  boolean hasOnly(BiConsumer<UUID, byte[]> handler) {
    return handlers.equals(List.of(handler));
  }

  /**
   * Gives the command to every handler.
   *
   * @throws DependencyUnavailableException if a handler couldn't handle it now but may soon
   */
  void deliver(UUID roomId, byte[] command) {
    DependencyUnavailableException unavailable = null;
    for (BiConsumer<UUID, byte[]> handler : handlers) {
      try {
        handler.accept(roomId, command.clone());
      } catch (DependencyUnavailableException e) {
        unavailable = e;
      } catch (RuntimeException e) {
        logger.warn("Room router handler failed for room {}", roomId, e);
      }
    }
    if (unavailable != null) {
      throw unavailable;
    }
  }
}
