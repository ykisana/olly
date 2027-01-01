package io.github.ykisana.olly.room.web;

import io.github.ykisana.olly.room.ResumedRoom;
import io.github.ykisana.olly.room.Viewer;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

record ResumedRoomResponse(
    UUID roomId,
    UUID sessionId,
    String role,
    @Nullable UUID participantId,
    @Nullable String displayName,
    long version,
    @Nullable Instant nextDeadline,
    JsonNode view) {

  static ResumedRoomResponse from(ResumedRoom resumed) {
    String role = resumed.viewer() instanceof Viewer.Host ? "HOST" : "PLAYER";
    return new ResumedRoomResponse(
        resumed.roomId(),
        resumed.sessionId(),
        role,
        resumed.participantId(),
        resumed.displayName(),
        resumed.version(),
        resumed.nextDeadline(),
        resumed.view());
  }
}
