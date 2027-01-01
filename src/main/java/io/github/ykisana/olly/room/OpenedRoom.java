package io.github.ykisana.olly.room;

import io.github.ykisana.olly.session.SessionKind;
import java.time.Instant;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/** Returned once when a host opens a room for a session, carrying the secret host token. */
public record OpenedRoom(
    UUID roomId,
    UUID sessionId,
    String joinCode,
    SessionKind kind,
    String hostToken,
    long version,
    Instant nextDeadline,
    JsonNode view) {}
