package io.github.ykisana.olly.room.web;

import io.github.ykisana.olly.room.RoomSummary;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

record RoomSummaryResponse(
    UUID roomId,
    UUID sessionId,
    String kind,
    long version,
    int participantCount,
    @Nullable Instant nextDeadline) {

  static RoomSummaryResponse from(RoomSummary summary) {
    return new RoomSummaryResponse(
        summary.roomId(),
        summary.sessionId(),
        summary.kind().id(),
        summary.version(),
        summary.participantCount(),
        summary.nextDeadline());
  }
}
