package io.github.ykisana.olly.room;

import io.github.ykisana.olly.session.SessionKind;
import java.time.Instant;
import java.util.UUID;

/** Public metadata for an active room, with no tokens or private game state. */
public record RoomSummary(
    UUID roomId,
    UUID sessionId,
    SessionKind kind,
    long version,
    int participantCount,
    Instant nextDeadline) {}
