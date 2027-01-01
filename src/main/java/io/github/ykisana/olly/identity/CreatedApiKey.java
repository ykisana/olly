package io.github.ykisana.olly.identity;

/** Returned once when an API key is created, carrying the plaintext secret key. */
public record CreatedApiKey(ApiKeySummary key, String secretKey) {}
