package io.github.ykisana.olly;

public class InvalidPageRequestException extends RuntimeException {
  InvalidPageRequestException(String message) {
    super(message);
  }
}
