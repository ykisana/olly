package io.github.ykisana.olly.integration;

/** Raised when a webhook URL fails scheme, syntax or SSRF address validation. */
public class InvalidWebhookUrlException extends RuntimeException {
  public InvalidWebhookUrlException(String message) {
    super(message);
  }
}
