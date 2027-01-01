package io.github.ykisana.olly.room.web;

import io.github.ykisana.olly.room.RoomViewSnapshot;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

record RoomViewResponse(UUID roomId, long version, @Nullable Instant nextDeadline, JsonNode view) {
  static RoomViewResponse from(RoomViewSnapshot snapshot) {
    return new RoomViewResponse(
        snapshot.roomId(), snapshot.version(), snapshot.nextDeadline(), snapshot.view());
  }
}
