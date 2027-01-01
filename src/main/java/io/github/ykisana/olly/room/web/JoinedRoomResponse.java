package io.github.ykisana.olly.room.web;

import io.github.ykisana.olly.room.JoinedRoom;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

record JoinedRoomResponse(
    UUID roomId,
    UUID sessionId,
    UUID participantId,
    String displayName,
    String resumeToken,
    long version,
    @Nullable Instant nextDeadline,
    JsonNode view) {

  static JoinedRoomResponse from(JoinedRoom joined) {
    return new JoinedRoomResponse(
        joined.roomId(),
        joined.sessionId(),
        joined.participantId(),
        joined.displayName(),
        joined.resumeToken(),
        joined.version(),
        joined.nextDeadline(),
        joined.view());
  }
}
