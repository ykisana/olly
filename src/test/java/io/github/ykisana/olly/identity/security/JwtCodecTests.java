package io.github.ykisana.olly.identity.security;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class JwtCodecTests {
  private static final byte[] SECRET =
      "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8);
  private static final byte[] OTHER_SECRET =
      "fedcba9876543210fedcba9876543210".getBytes(StandardCharsets.UTF_8);
  private static final Instant NOW = Instant.parse("2026-12-20T12:00:00Z");

  private final JsonMapper json = JsonMapper.builder().build();
  private final JwtCodec codec = new JwtCodec(json);

  @Test
  void signsAndVerifiesValidHs256Token() {
    String token =
        codec.signHs256(
            Map.of(
                "iss",
                "olly",
                "sub",
                "user-1",
                "nbf",
                NOW.minusSeconds(10).getEpochSecond(),
                "exp",
                NOW.plusSeconds(300).getEpochSecond()),
            SECRET);

    assertThat(codec.verifyHs256(token, SECRET, NOW))
        .isPresent()
        .get()
        .satisfies(verified -> {
          assertThat(verified.stringClaim("iss")).contains("olly");
          assertThat(verified.stringClaim("sub")).contains("user-1");
        });
  }

  @Test
  void takesTokensWithClaimsThatAreNull() {
    Map<String, Object> claims = new HashMap<>();
    claims.put("sub", "user-1");
    claims.put("email", null);
    claims.put("exp", NOW.plusSeconds(60).getEpochSecond());

    assertThat(codec.verifyHs256(codec.signHs256(claims, SECRET), SECRET, NOW))
        .hasValueSatisfying(verified -> {
          assertThat(verified.stringClaim("sub")).contains("user-1");
          assertThat(verified.stringClaim("email")).isEmpty();
        });
  }

  @Test
  void rejectsWrongSecretAndTamperedPayload() {
    String token =
        codec.signHs256(
            Map.of("sub", "user-1", "exp", NOW.plusSeconds(60).getEpochSecond()), SECRET);

    assertThat(codec.verifyHs256(token, OTHER_SECRET, NOW)).isEmpty();

    String[] parts = token.split("\\.");
    String tamperedPayload =
        Base64.getUrlEncoder()
            .withoutPadding()
            .encodeToString(
                json.writeValueAsBytes(
                    Map.of("sub", "admin", "exp", NOW.plusSeconds(60).getEpochSecond())));
    assertThat(codec.verifyHs256(parts[0] + "." + tamperedPayload + "." + parts[2], SECRET, NOW))
        .isEmpty();
  }

  @Test
  void rejectsAlgNoneAndUnsignedTokens() {
    Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
    String header = encoder.encodeToString("{\"alg\":\"none\",\"typ\":\"JWT\"}".getBytes());
    String payload =
        encoder.encodeToString(
            ("{\"sub\":\"u\",\"exp\":" + NOW.plusSeconds(60).getEpochSecond() + "}").getBytes());
    assertThat(codec.verifyHs256(header + "." + payload + ".", SECRET, NOW)).isEmpty();
    assertThat(codec.verifyHs256(header + "." + payload + ".AAAA", SECRET, NOW)).isEmpty();
  }

  @Test
  void enforcesExpAndNbf() {
    String expired = codec.signHs256(Map.of("sub", "u", "exp", NOW.getEpochSecond()), SECRET);
    assertThat(codec.verifyHs256(expired, SECRET, NOW)).isEmpty();

    String missingExp = codec.signHs256(Map.of("sub", "u"), SECRET);
    assertThat(codec.verifyHs256(missingExp, SECRET, NOW)).isEmpty();

    String notYetValid =
        codec.signHs256(
            Map.of(
                "sub", "u",
                "nbf", NOW.plusSeconds(5).getEpochSecond(),
                "exp", NOW.plusSeconds(60).getEpochSecond()),
            SECRET);
    assertThat(codec.verifyHs256(notYetValid, SECRET, NOW)).isEmpty();
    assertThat(codec.verifyHs256(notYetValid, SECRET, NOW.plusSeconds(5))).isPresent();
  }

  @Test
  void rejectsMalformedTokens() {
    assertThat(codec.verifyHs256(null, SECRET, NOW)).isEmpty();
    assertThat(codec.verifyHs256("", SECRET, NOW)).isEmpty();
    assertThat(codec.verifyHs256("a.b", SECRET, NOW)).isEmpty();
    assertThat(codec.verifyHs256("a.b.c.d", SECRET, NOW)).isEmpty();
    assertThat(codec.verifyHs256("!!!.@@@.###", SECRET, NOW)).isEmpty();
  }
}
