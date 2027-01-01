package io.github.ykisana.olly.voting.tally;

import static io.github.ykisana.olly.voting.tally.TallySnapshot.FINAL_SEQ;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;

import io.github.ykisana.olly.identity.TenantContext;
import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.session.InteractionOpened;
import io.github.ykisana.olly.session.InteractionService;
import io.github.ykisana.olly.session.SessionKind;
import io.github.ykisana.olly.session.SessionService;
import io.github.ykisana.olly.voting.ingest.VoteWindows;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(
    properties = {
      "spring.modulith.events.staleness.published=1s",
      "spring.modulith.events.staleness.check-interval=100ms"
    })
class EventRecoveryTests {
  private static final Map<String, Long> ZEROS = Map.of("1", 0L, "2", 0L);

  @Autowired SessionService sessions;
  @Autowired InteractionService interactions;
  @Autowired TallyService tallies;
  @Autowired VoteWindows windows;
  @Autowired PubSub pubSub;
  @Autowired JdbcClient jdbc;
  @Autowired JsonMapper json;
  @Autowired MeterRegistry meters;
  @MockitoSpyBean TallyView view;

  @Test
  void publishesTheCountsOfAPollWhoseInstanceStoppedRightAfterOpeningIt() {
    doThrow(new IllegalStateException("not published")).when(view).put(any());
    UUID poll = openPoll();
    await().until(() -> setUnfinished(poll) == 1);
    doCallRealMethod().when(view).put(any());

    await()
        .atMost(Duration.ofSeconds(20))
        .untilAsserted(() ->
            assertThat(view.latest(poll))
                .hasValueSatisfying(tally -> assertThat(tally.counts()).isEqualTo(ZEROS)));
  }

  @Test
  void showsTheSavedResultWhenTheViewDoesNotGetIt() {
    UUID poll = openPoll();
    await().until(() -> view.latest(poll).isPresent());
    doThrow(new IllegalStateException("not stored"))
        .when(view)
        .put(argThat(tally -> tally != null && tally.interactionId().equals(poll)));

    interactions.close(poll);

    await()
        .untilAsserted(
            () -> assertThat(tallies.latest(poll)).map(TallySnapshot::seq).hasValue(FINAL_SEQ));
  }

  @Test
  void aLateOpenDoesNotShowZeroCountsForAClosedPoll() {
    UUID poll = openPoll();
    interactions.close(poll);
    TallyView empty = new InMemoryTallyView();

    new TallyPublisher(windows, empty, pubSub, json, Clock.systemUTC(), meters)
        .on(
            new InteractionOpened(
                poll,
                UUID.randomUUID(),
                TenantContext.DEFAULT_TENANT_ID,
                InteractionKind.POLL,
                Set.of("1", "2"),
                Instant.now(),
                null));

    assertThat(empty.latest(poll)).isEmpty();
  }

  /** Leaves the poll's failed event as it is when the instance stops before the listener runs. */
  private int setUnfinished(UUID poll) {
    return jdbc.sql(
            """
            UPDATE event_publication SET status = 'PUBLISHED'
            WHERE status = 'FAILED' AND listener_id LIKE '%TallyPublisher%'
              AND serialized_event LIKE :poll
            """)
        .param("poll", "%" + poll + "%")
        .update();
  }

  private UUID openPoll() {
    UUID poll =
        interactions
            .create(
                sessions.create(SessionKind.POLL).getId(),
                InteractionKind.POLL,
                json.valueToTree(
                    Map.of("question", "Tea or coffee?", "options", List.of("Tea", "Coffee"))))
            .getId();
    interactions.open(poll);
    return poll;
  }
}
