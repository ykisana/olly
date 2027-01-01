package io.github.ykisana.olly.identity;

/** Thrown when an operation conflicts with an API key's current state (such as already revoked). */
public class ApiKeyStateException extends RuntimeException {
  public ApiKeyStateException(String message) {
    super(message);
  }
}
