package io.github.ykisana.olly.voting;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ykisana.olly.session.Interaction;
import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.session.InteractionService;
import io.github.ykisana.olly.session.Session;
import io.github.ykisana.olly.session.SessionKind;
import io.github.ykisana.olly.session.SessionService;
import io.github.ykisana.olly.voting.ingest.VoteService;
import io.github.ykisana.olly.voting.result.ResultService;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.modulith.events.ApplicationModuleListener;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(properties = "olly.voting.close-grace=50ms")
@Import(AbstractLargeQuizTests.Announced.class)
abstract class AbstractLargeQuizTests {
  private static final int WINNERS = 500;

  @Autowired SessionService sessions;
  @Autowired InteractionService interactions;
  @Autowired VoteService votes;
  @Autowired ResultService results;
  @Autowired Announced announced;
  @Autowired JsonMapper json;

  @Test
  void savesAndAnnouncesTheResultHoweverManyParticipantsScore() {
    Session session = sessions.create(SessionKind.QUIZ);
    Interaction quiz =
        interactions.create(
            session.getId(),
            InteractionKind.QUIZ,
            json.valueToTree(
                Map.of(
                    "question", "Capital of Japan?",
                    "options", List.of("Osaka", "Tokyo"),
                    "correctOption", "2")));
    interactions.open(quiz.getId());
    for (int i = 0; i < WINNERS; i++) {
      vote(quiz);
    }

    interactions.close(quiz.getId());

    await().until(() -> results.find(quiz.getId()).isPresent());
    assertThat(results.find(quiz.getId()).orElseThrow().counts())
        .isEqualTo(Map.of("1", 0L, "2", (long) WINNERS));
    await()
        .untilAsserted(() ->
            assertThat(announced.results())
                .anyMatch(result ->
                    result.interactionId().equals(quiz.getId())
                        && result.pointsAwarded().size() == WINNERS));
  }

  private void vote(Interaction quiz) {
    votes.cast(quiz.getId(), UUID.randomUUID(), UUID.randomUUID(), "2");
  }

  @TestConfiguration(proxyBeanMethods = false)
  static class Announced {
    private final List<InteractionResultFinalized> results = new CopyOnWriteArrayList<>();

    List<InteractionResultFinalized> results() {
      return results;
    }

    @ApplicationModuleListener
    void on(InteractionResultFinalized result) {
      results.add(result);
    }
  }
}
