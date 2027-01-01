package io.github.ykisana.olly.voting.tally;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import io.github.ykisana.olly.session.Interaction;
import io.github.ykisana.olly.session.InteractionClosed;
import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.session.InteractionService;
import io.github.ykisana.olly.session.SessionKind;
import io.github.ykisana.olly.session.SessionService;
import io.github.ykisana.olly.voting.InteractionResultFinalized;
import io.github.ykisana.olly.voting.ingest.Vote;
import io.github.ykisana.olly.voting.ingest.VoteLog;
import io.github.ykisana.olly.voting.leaderboard.LeaderboardEntry;
import io.github.ykisana.olly.voting.leaderboard.LeaderboardService;
import io.github.ykisana.olly.voting.result.InteractionResult;
import io.github.ykisana.olly.voting.result.ResultService;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.context.event.EventListener;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(properties = "olly.voting.close-grace=0s")
@Import(AbstractResultFinalizerTests.LifecycleHooks.class)
abstract class AbstractResultFinalizerTests {
  @Autowired SessionService sessions;
  @Autowired InteractionService interactions;
  @Autowired VoteLog log;
  @Autowired ResultService results;
  @Autowired LeaderboardService leaderboard;
  @Autowired LifecycleHooks lifecycle;
  @Autowired JsonMapper json;

  @Test
  void countsVotesReceivedByTheCloseAsTheyWereThen() {
    UUID poll = openPoll();
    UUID changedAfterwards = UUID.randomUUID();
    log.append(vote(poll, changedAfterwards, "1", Instant.now()));
    lifecycle.onClose =
        closed -> {
          Instant justAfter = closed.closedAt().plus(1, ChronoUnit.MICROS);
          log.append(vote(poll, UUID.randomUUID(), "2", closed.closedAt()));
          log.append(vote(poll, changedAfterwards, "2", justAfter));
          log.append(vote(poll, UUID.randomUUID(), "2", justAfter));
        };

    interactions.close(poll);

    assertThat(awaitResult(poll).counts()).isEqualTo(Map.of("1", 1L, "2", 1L));
  }

  @Test
  void countsARetriedVoteOnceAndOnlyWhereItWasFirstStored() {
    UUID poll = openPoll();
    UUID changed = UUID.randomUUID();
    Vote first = vote(poll, changed, "1", Instant.now());
    log.append(first);
    log.append(vote(poll, changed, "2", Instant.now()));
    log.append(first);

    interactions.close(poll);

    assertThat(awaitResult(poll).counts()).isEqualTo(Map.of("1", 0L, "2", 1L));
  }

  @Test
  void countsAVoteWhoseRetryArrivedAfterTheCloseButWasStoredFirst() {
    UUID poll = openPoll();
    Vote original = vote(poll, UUID.randomUUID(), "1", Instant.now());
    log.append(
        new Vote(
            original.voteId(),
            poll,
            original.kind(),
            original.participantId(),
            original.choice(),
            Instant.now().plus(1, ChronoUnit.HOURS)));
    log.append(original);

    interactions.close(poll);

    assertThat(awaitResult(poll).counts()).isEqualTo(Map.of("1", 1L, "2", 0L));
  }

  @Test
  void savesEverythingOnceWhenTheFirstAttemptFails() {
    UUID session = sessions.create(SessionKind.QUIZ).getId();
    Interaction quiz =
        interactions.create(
            session,
            InteractionKind.QUIZ,
            json.valueToTree(
                Map.of(
                    "question", "Capital of Japan?",
                    "options", List.of("Osaka", "Tokyo"),
                    "correctOption", "2")));
    UUID id = quiz.getId();
    Instant openedAt = interactions.open(id).getOpenedAt();
    UUID scorer = UUID.randomUUID();
    log.append(new Vote(UUID.randomUUID(), id, InteractionKind.QUIZ, scorer, "2", openedAt));
    lifecycle.failOnceFor = id;

    interactions.close(id);

    awaitResult(id);
    assertThat(lifecycle.failOnceFor).isNull();
    assertThat(leaderboard.top(session))
        .extracting(LeaderboardEntry::participantId, LeaderboardEntry::score)
        .containsExactly(tuple(scorer, 1000L));
  }

  private UUID openPoll() {
    UUID id =
        interactions
            .create(
                sessions.create(SessionKind.POLL).getId(),
                InteractionKind.POLL,
                json.valueToTree(
                    Map.of("question", "Tea or coffee?", "options", List.of("Tea", "Coffee"))))
            .getId();
    interactions.open(id);
    return id;
  }

  private InteractionResult awaitResult(UUID id) {
    return await().until(() -> results.find(id), Optional::isPresent).orElseThrow();
  }

  private static Vote vote(UUID interaction, UUID participant, String choice, Instant receivedAt) {
    return new Vote(
        UUID.randomUUID(), interaction, InteractionKind.POLL, participant, choice, receivedAt);
  }

  /** Runs inside the transactions that close an interaction and save its result. */
  static class LifecycleHooks {
    private volatile Consumer<InteractionClosed> onClose = _ -> {};
    private volatile UUID failOnceFor;

    @EventListener
    void on(InteractionClosed event) {
      onClose.accept(event);
      onClose = _ -> {};
    }

    @EventListener
    void on(InteractionResultFinalized event) {
      if (event.interactionId().equals(failOnceFor)) {
        failOnceFor = null;
        throw new IllegalStateException("first attempt fails");
      }
    }
  }
}
