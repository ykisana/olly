package io.github.ykisana.olly.room;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;
import java.util.UUID;
import java.util.regex.Pattern;

/** Generates opaque host and resume tokens and compares their SHA-256 digests in constant time. */
final class RoomTokens {
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final Base64.Encoder BASE64 = Base64.getUrlEncoder().withoutPadding();
  private static final HexFormat HEX = HexFormat.of();
  private static final int TOKEN_BYTES = 32;
  private static final Pattern CHOSEN = Pattern.compile("[A-Za-z0-9_-]{43}");

  private RoomTokens() {}

  static String generate() {
    byte[] bytes = new byte[TOKEN_BYTES];
    RANDOM.nextBytes(bytes);
    return BASE64.encodeToString(bytes);
  }

  /** The token a client made up, or a new one without it. */
  static String require(String chosen) {
    if (chosen == null) {
      return generate();
    }
    if (!CHOSEN.matcher(chosen).matches()) {
      throw new IllegalArgumentException(
          "A room token must be 32 random bytes in Base64 for URLs, without padding.");
    }
    return chosen;
  }

  /**
   * An id for what the token gives access to within the scope, such as a seat in a room. A repeated
   * request gets the same id, and nobody can tell the token from it.
   */
  static UUID id(UUID scope, String token) {
    ByteBuffer digest = ByteBuffer.wrap(sha256("id:" + scope + ":" + token));
    // Version 8, for ids made in a way of one's own.
    return new UUID(
        digest.getLong() & ~0xF000L | 0x8000L,
        digest.getLong() & 0x3FFFFFFFFFFFFFFFL | 0x8000000000000000L);
  }

  static String hash(String token) {
    if (token == null || token.isBlank()) {
      throw new InvalidRoomTokenException("Room token must not be blank.");
    }
    return HEX.formatHex(sha256(token.strip()));
  }

  private static byte[] sha256(String text) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 not available", e);
    }
  }

  static boolean matches(String expectedHash, String candidateHash) {
    if (expectedHash == null || candidateHash == null) {
      return false;
    }
    return MessageDigest.isEqual(
        expectedHash.getBytes(StandardCharsets.UTF_8),
        candidateHash.getBytes(StandardCharsets.UTF_8));
  }
}
