package io.github.ykisana.olly.identity;

import java.time.Instant;
import java.util.UUID;

/** Short-lived signed participant JWT bound to one participant in one tenant. */
public record IssuedParticipantToken(
    UUID participantId, UUID tenantId, String token, Instant expiresAt) {}
