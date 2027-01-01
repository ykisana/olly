package io.github.ykisana.olly.voting.ingest;

import io.github.ykisana.olly.session.InteractionKind;
import java.time.Instant;
import java.util.UUID;

/** An accepted vote. It names its interaction's kind, so consumers can pick the kind's stages. */
public record Vote(
    UUID voteId,
    UUID interactionId,
    InteractionKind kind,
    UUID participantId,
    String choice,
    Instant receivedAt) {}
