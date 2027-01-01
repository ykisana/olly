package io.github.ykisana.olly.room;

/** Thrown when a join or input violates the room game's rules. */
public class RoomInputException extends RuntimeException {
  public RoomInputException(String message) {
    super(message);
  }
}
