package io.github.ykisana.olly.room;

import java.time.Instant;
import java.util.UUID;
import java.util.function.Function;
import tools.jackson.databind.JsonNode;

/**
 * One version of a room, read once, from which each of its viewers gets their own view.
 *
 * @param views makes one viewer's view
 */
public record RoomProjection(
    UUID roomId, long version, Instant nextDeadline, Function<Viewer, JsonNode> views) {
  public RoomViewSnapshot viewFor(Viewer viewer) {
    return new RoomViewSnapshot(roomId, version, nextDeadline, views.apply(viewer));
  }
}
