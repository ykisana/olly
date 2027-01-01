package io.github.ykisana.olly.identity.web;

import io.github.ykisana.olly.identity.IssuedParticipantToken;
import java.time.Instant;
import java.util.UUID;

record ParticipantTokenResponse(
    UUID participantId, UUID tenantId, String token, Instant expiresAt) {
  static ParticipantTokenResponse from(IssuedParticipantToken issued) {
    return new ParticipantTokenResponse(
        issued.participantId(), issued.tenantId(), issued.token(), issued.expiresAt());
  }
}
