package io.github.ykisana.olly.room;

import io.github.ykisana.olly.session.SessionKind;
import java.time.Instant;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * SPI for stateful room games. Implementations must be stateless and deterministic: all per-room
 * data lives in {@code S}, timers use absolute instants supplied as {@code now}, and {@link #view}
 * returns only what the given {@link Viewer} is allowed to see.
 */
public interface RoomGame<S> {
  /** Session kind handled by this game, such as {@code prompt} or a plugin kind. */
  SessionKind kind();

  /** Creates the initial state for a newly opened room. It can't award points. */
  RoomTransition<S> initialState(UUID roomId, Instant now);

  /** Handles a participant joining the room. It can't award points. */
  RoomTransition<S> onJoin(S state, Participant participant, Instant now);

  /**
   * Handles a host or participant input. Throw {@link RoomInputException} to reject it.
   *
   * @param now when the input is handled, from which any new deadline counts. That can be a while
   *     after {@link RoomInput#receivedAt()}, which tells whether it came in time.
   */
  RoomTransition<S> onInput(S state, RoomInput input, Instant now);

  /**
   * Handles a scheduled absolute deadline firing. Implementations should tolerate early or
   * duplicate ticks by checking {@code now} against their stored deadline.
   */
  RoomTransition<S> onTick(S state, Instant now);

  /**
   * Builds the JSON view for one viewer (the host or a specific participant). Must never include
   * private data meant for other participants, or change the state, which the views of all viewers
   * are made from.
   */
  JsonNode view(S state, Viewer viewer);

  /** Serializes state into bytes for room state snapshots. */
  byte[] serialize(S state);

  /** Restores state from previously serialized snapshot bytes. */
  S deserialize(byte[] bytes);
}
