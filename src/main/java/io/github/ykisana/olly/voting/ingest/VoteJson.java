package io.github.ykisana.olly.voting.ingest;

import static java.util.Objects.requireNonNull;

import io.github.ykisana.olly.session.InteractionKind;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/** Shared JSON wire format for {@link Vote} records stored in Kafka. */
public final class VoteJson {
  private VoteJson() {}

  public static byte[] write(JsonMapper json, Vote vote) {
    return json.writeValueAsBytes(VoteRecord.from(vote));
  }

  /** Returns the vote, or empty if the record isn't one, because reading it again won't help. */
  public static Optional<Vote> read(JsonMapper json, byte[] payload) {
    try {
      return Optional.of(json.readValue(payload, VoteRecord.class).toVote());
    } catch (JacksonException | IllegalArgumentException | NullPointerException e) {
      return Optional.empty();
    }
  }

  private record VoteRecord(
      UUID voteId,
      UUID interactionId,
      String kind,
      UUID participantId,
      String choice,
      Instant receivedAt) {

    static VoteRecord from(Vote vote) {
      return new VoteRecord(
          vote.voteId(),
          vote.interactionId(),
          vote.kind().id(),
          vote.participantId(),
          vote.choice(),
          vote.receivedAt());
    }

    Vote toVote() {
      return new Vote(
          requireNonNull(voteId),
          requireNonNull(interactionId),
          new InteractionKind(kind),
          requireNonNull(participantId),
          requireNonNull(choice),
          requireNonNull(receivedAt));
    }
  }
}
