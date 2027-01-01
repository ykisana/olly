package io.github.ykisana.olly.room;

import io.github.ykisana.olly.room.state.RoomSnapshot;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Self-contained room state stored in {@code RoomSnapshot#state()}. Holds hashed host and
 * participant resume tokens, recent idempotency keys and the game's serialized state so any node
 * restoring a snapshot can verify reconnects and build views immediately.
 */
record RoomEnvelope(
    String hostTokenHash,
    Map<UUID, StoredParticipant> participants,
    List<UUID> recentInputIds,
    byte[] gameState,
    PendingAward pendingAward) {

  static final int MAX_RECENT_INPUTS = 500;

  RoomEnvelope {
    participants = participants == null ? Map.of() : new LinkedHashMap<>(participants);
    recentInputIds = recentInputIds == null ? List.of() : List.copyOf(recentInputIds);
    gameState = gameState == null ? new byte[0] : gameState.clone();
  }

  static RoomEnvelope initial(String hostTokenHash, byte[] gameState) {
    return new RoomEnvelope(hostTokenHash, Map.of(), List.of(), gameState, null);
  }

  boolean isHost(String tokenHash) {
    return RoomTokens.matches(hostTokenHash, tokenHash);
  }

  Viewer resolveActor(String tokenHash) {
    if (isHost(tokenHash)) {
      return Viewer.host();
    }
    for (StoredParticipant participant : participants.values()) {
      if (RoomTokens.matches(participant.resumeTokenHash(), tokenHash)) {
        return Viewer.player(participant.id());
      }
    }
    throw new InvalidRoomTokenException("Invalid room token.");
  }

  Optional<StoredParticipant> participant(UUID participantId) {
    return Optional.ofNullable(participants.get(participantId));
  }

  boolean hasProcessedInput(UUID inputId) {
    return recentInputIds.contains(inputId);
  }

  /** Whether the command's transition is only waiting for its points to be saved. */
  boolean isWaitingFor(UUID commandId) {
    return pendingAward != null && pendingAward.commandId().equals(commandId);
  }

  RoomEnvelope withParticipant(
      Participant participant, String resumeTokenHash, byte[] nextGameState) {
    Map<UUID, StoredParticipant> updated = new LinkedHashMap<>(participants);
    updated.put(
        participant.id(),
        new StoredParticipant(
            participant.id(), participant.displayName(), participant.joinedAt(), resumeTokenHash));
    return new RoomEnvelope(hostTokenHash, updated, recentInputIds, nextGameState, null);
  }

  RoomEnvelope withInput(UUID inputId, byte[] nextGameState) {
    List<UUID> updated = new ArrayList<>(recentInputIds);
    updated.add(inputId);
    if (updated.size() > MAX_RECENT_INPUTS) {
      updated = updated.subList(updated.size() - MAX_RECENT_INPUTS, updated.size());
    }
    return new RoomEnvelope(hostTokenHash, participants, updated, nextGameState, null);
  }

  RoomEnvelope withGameState(byte[] nextGameState) {
    return new RoomEnvelope(hostTokenHash, participants, recentInputIds, nextGameState, null);
  }

  RoomEnvelope withPendingAward(PendingAward award) {
    return new RoomEnvelope(hostTokenHash, participants, recentInputIds, gameState, award);
  }

  /** The game's own deadline, where a pending award's snapshot has the time of its next attempt. */
  Instant gameDeadline(RoomSnapshot snapshot) {
    return pendingAward == null ? snapshot.nextDeadline() : pendingAward.currentDeadline();
  }

  record StoredParticipant(UUID id, String displayName, Instant joinedAt, String resumeTokenHash) {}

  /**
   * A transition that applies once its points are on the leaderboard. Until then the room stays as
   * it was.
   *
   * @param id identifies the award, so it's added to the leaderboard only once
   * @param commandId the command that caused the transition
   * @param next the room after the transition
   * @param nextDeadline the game's deadline after the transition
   * @param currentDeadline the game's deadline until then
   */
  record PendingAward(
      UUID id,
      UUID commandId,
      Map<UUID, Long> points,
      RoomEnvelope next,
      Instant nextDeadline,
      Instant awardedAt,
      Instant currentDeadline) {}
}
