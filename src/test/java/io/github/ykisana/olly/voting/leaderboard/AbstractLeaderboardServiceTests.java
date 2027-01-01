package io.github.ykisana.olly.voting.leaderboard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.ykisana.olly.identity.TenantContext;
import io.github.ykisana.olly.session.SessionKind;
import io.github.ykisana.olly.session.SessionNotFoundException;
import io.github.ykisana.olly.session.SessionService;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
abstract class AbstractLeaderboardServiceTests {

  @Autowired LeaderboardService leaderboard;

  @Autowired SessionService sessions;

  @Test
  void accumulatesScoresAcrossRoundsAndAppliesCompetitionRanking() {
    UUID sessionId = sessions.create(SessionKind.QUIZ).getId();
    UUID alice = UUID.fromString("00000000-0000-0000-0000-000000000010");
    UUID bob = UUID.fromString("00000000-0000-0000-0000-000000000020");
    UUID carol = UUID.fromString("00000000-0000-0000-0000-000000000030");

    leaderboard.award(
        sessionId, TenantContext.DEFAULT_TENANT_ID, Map.of(alice, 800L, bob, 600L, carol, 500L));
    leaderboard.award(sessionId, TenantContext.DEFAULT_TENANT_ID, Map.of(bob, 200L, carol, 100L));

    List<LeaderboardEntry> top = leaderboard.top(sessionId);
    assertThat(top)
        .containsExactly(
            new LeaderboardEntry(alice, 800L, 1),
            new LeaderboardEntry(bob, 800L, 1),
            new LeaderboardEntry(carol, 600L, 3));
    assertThat(leaderboard.top(sessionId, 2)).hasSize(2);
  }

  @Test
  void addsAnAwardOnlyOnce() {
    UUID sessionId = sessions.create(SessionKind.PROMPT).getId();
    UUID award = UUID.randomUUID();
    Map<UUID, Long> points = Map.of(UUID.randomUUID(), 300L);

    assertThat(leaderboard.awardOnce(award, sessionId, TenantContext.DEFAULT_TENANT_ID, points))
        .isTrue();
    assertThat(leaderboard.awardOnce(award, sessionId, TenantContext.DEFAULT_TENANT_ID, points))
        .isFalse();

    assertThat(leaderboard.top(sessionId))
        .extracting(LeaderboardEntry::score)
        .containsExactly(300L);
  }

  @Test
  void returnsEmptyForASessionWithNoScores() {
    UUID sessionId = sessions.create(SessionKind.QUIZ).getId();

    assertThat(leaderboard.top(sessionId)).isEmpty();
  }

  @Test
  void rejectsUnknownSessionInvalidLimitAndNegativePoints() {
    UUID sessionId = sessions.create(SessionKind.QUIZ).getId();

    assertThatThrownBy(() -> leaderboard.top(UUID.randomUUID()))
        .isInstanceOf(SessionNotFoundException.class);
    assertThatThrownBy(() -> leaderboard.top(sessionId, 0))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> leaderboard.top(sessionId, LeaderboardService.MAX_LIMIT + 1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
            leaderboard.award(
                sessionId, TenantContext.DEFAULT_TENANT_ID, Map.of(UUID.randomUUID(), -5L)))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
