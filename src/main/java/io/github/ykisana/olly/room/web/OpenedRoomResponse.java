package io.github.ykisana.olly.room.web;

import io.github.ykisana.olly.room.OpenedRoom;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

record OpenedRoomResponse(
    UUID roomId,
    UUID sessionId,
    String joinCode,
    String kind,
    String hostToken,
    long version,
    @Nullable Instant nextDeadline,
    JsonNode view) {

  static OpenedRoomResponse from(OpenedRoom opened) {
    return new OpenedRoomResponse(
        opened.roomId(),
        opened.sessionId(),
        opened.joinCode(),
        opened.kind().id(),
        opened.hostToken(),
        opened.version(),
        opened.nextDeadline(),
        opened.view());
  }
}
