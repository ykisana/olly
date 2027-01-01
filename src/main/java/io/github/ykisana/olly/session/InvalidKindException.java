package io.github.ykisana.olly.session;

/** The id isn't one that a kind of session or interaction can have. */
public class InvalidKindException extends IllegalArgumentException {

  InvalidKindException(String message) {
    super(message);
  }
}
