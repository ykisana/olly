package io.github.ykisana.olly.room;

/** Thrown when an operation conflicts with the room or session lifecycle state. */
public class RoomStateException extends RuntimeException {
  public RoomStateException(String message) {
    super(message);
  }

  RoomStateException(String message, Throwable cause) {
    super(message, cause);
  }
}
