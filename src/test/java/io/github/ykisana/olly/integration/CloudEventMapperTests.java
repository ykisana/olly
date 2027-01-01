package io.github.ykisana.olly.integration;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.ykisana.olly.Contracts;
import io.github.ykisana.olly.room.RoomRoundRevealed;
import io.github.ykisana.olly.session.InteractionClosed;
import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.session.InteractionOpened;
import io.github.ykisana.olly.session.SessionClosed;
import io.github.ykisana.olly.session.SessionCreated;
import io.github.ykisana.olly.session.SessionKind;
import io.github.ykisana.olly.voting.InteractionResultFinalized;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class CloudEventMapperTests {
  private static final Instant NOW = Instant.parse("2026-12-21T01:10:00Z");

  private final JsonMapper json = JsonMapper.builder().build();
  private final CloudEventMapper mapper = new CloudEventMapper();

  @Test
  void mapsAllDomainEventsToCloudEventsV1MatchingPublishedSchemas() {
    UUID tenantId = UUID.randomUUID();
    UUID sessionId = UUID.randomUUID();
    UUID interactionId = UUID.randomUUID();
    UUID roomId = UUID.randomUUID();
    UUID alice = UUID.randomUUID();

    MappedCloudEvent sessionCreated =
        mapper.from(new SessionCreated(sessionId, tenantId, SessionKind.POLL, "ABCD23", NOW));
    MappedCloudEvent sessionClosed =
        mapper.from(new SessionClosed(sessionId, tenantId, SessionKind.POLL, NOW.plusSeconds(30)));
    MappedCloudEvent interactionOpened =
        mapper.from(
            new InteractionOpened(
                interactionId,
                sessionId,
                tenantId,
                InteractionKind.QUIZ,
                Set.of("2", "1"),
                NOW,
                "2"));
    MappedCloudEvent interactionClosed =
        mapper.from(new InteractionClosed(interactionId, tenantId, NOW.plusSeconds(10)));
    MappedCloudEvent resultFinalized =
        mapper.from(
            new InteractionResultFinalized(
                interactionId,
                sessionId,
                tenantId,
                Map.of("1", 1L, "2", 3L),
                List.of("2"),
                Map.of(alice, 1000L),
                NOW.plusSeconds(12)));
    MappedCloudEvent roundRevealed =
        mapper.from(
            new RoomRoundRevealed(
                roomId,
                sessionId,
                tenantId,
                SessionKind.PROMPT,
                7L,
                Map.of(alice, 500L),
                NOW.plusSeconds(20)));

    List<MappedCloudEvent> all =
        List.of(
            sessionCreated,
            sessionClosed,
            interactionOpened,
            interactionClosed,
            resultFinalized,
            roundRevealed);

    Set<String> seenTypes = new HashSet<>();

    for (MappedCloudEvent mapped : all) {
      assertThat(mapped.tenantId()).isEqualTo(tenantId);
      JsonNode serialized = json.readTree(json.writeValueAsString(mapped.event()));

      Contracts.assertMatches(serialized, "cloudevents/envelope.schema.json");
      assertThat(serialized.get("source").stringValue()).isEqualTo("/tenants/" + tenantId);

      String type = serialized.get("type").stringValue();
      seenTypes.add(type);
      String schemaFile = type.substring("io.github.olly.".length()) + ".schema.json";
      Contracts.assertMatches(serialized.get("data"), "cloudevents/" + schemaFile);
    }

    assertThat(seenTypes).containsExactlyInAnyOrderElementsOf(CloudEventTypes.ALL);

    // Quiz correctChoice must never leak into interaction.opened.v1 payloads.
    assertThat(interactionOpened.event().data()).doesNotContainKey("correctChoice");
    assertThat(interactionOpened.event().data().get("choices")).isEqualTo(List.of("1", "2"));
  }
}
