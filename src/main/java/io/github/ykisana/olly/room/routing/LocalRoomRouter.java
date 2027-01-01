package io.github.ykisana.olly.room.routing;

import java.util.Objects;
import java.util.UUID;
import java.util.function.BiConsumer;

/**
 * In-process {@link RoomRouter} for standalone mode. Striped per-room locks serialize commands for
 * the same room while letting different rooms proceed concurrently without unbounded lock storage.
 */
class LocalRoomRouter implements RoomRouter {
  private static final int STRIPES = 1024;

  private final Object[] locks = new Object[STRIPES];
  private final RoomHandlers handlers = new RoomHandlers();

  LocalRoomRouter() {
    for (int i = 0; i < locks.length; i++) {
      locks[i] = new Object();
    }
  }

  @Override
  public void route(UUID roomId, byte[] command) {
    Objects.requireNonNull(roomId, "roomId");
    Objects.requireNonNull(command, "command");
    byte[] copy = command.clone();
    synchronized (locks[Math.floorMod(roomId.hashCode(), locks.length)]) {
      handlers.deliver(roomId, copy);
    }
  }

  @Override
  public Subscription subscribe(BiConsumer<UUID, byte[]> handler) {
    Objects.requireNonNull(handler, "handler");
    handlers.add(handler);
    return () -> handlers.remove(handler);
  }
}
