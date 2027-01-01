package io.github.ykisana.olly.session.web;

import com.fasterxml.jackson.annotation.JsonRawValue;
import io.github.ykisana.olly.session.Interaction;
import io.swagger.v3.oas.annotations.media.Schema;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

record InteractionResponse(
    UUID id,
    UUID sessionId,
    String kind,
    Interaction.State state,
    @Schema(implementation = Object.class) @JsonRawValue String definition,
    Instant createdAt,
    @Nullable Instant openedAt,
    @Nullable Instant closedAt) {

  static InteractionResponse from(Interaction interaction, String publicDefinition) {
    return new InteractionResponse(
        interaction.getId(),
        interaction.getSessionId(),
        interaction.getKind().id(),
        interaction.getState(),
        publicDefinition,
        interaction.getCreatedAt(),
        interaction.getOpenedAt(),
        interaction.getClosedAt());
  }
}
