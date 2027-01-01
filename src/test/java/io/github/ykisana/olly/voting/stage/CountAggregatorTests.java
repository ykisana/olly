package io.github.ykisana.olly.voting.stage;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.voting.ingest.Vote;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class CountAggregatorTests {
  private final Aggregate aggregate = new CountAggregator().start();
  private final UUID alice = UUID.randomUUID();
  private final UUID bob = UUID.randomUUID();

  @Test
  void countsEachParticipantsLatestVoteOnce() {
    assertThat(aggregate.apply(vote(alice, "1"))).isTrue();
    assertThat(aggregate.apply(vote(bob, "1"))).isTrue();
    assertThat(aggregate.apply(vote(alice, "2"))).isTrue();
    assertThat(aggregate.apply(vote(alice, "2"))).isFalse();

    assertThat(aggregate.counts()).isEqualTo(Map.of("1", 1L, "2", 1L));
  }

  @Test
  void neverShowsAVoteTwiceOrNotAtAllWhileItMoves() {
    aggregate.apply(vote(alice, "1"));
    Vote toSecond = vote(alice, "2");
    Vote toFirst = vote(alice, "1");
    CompletableFuture<Void> changes =
        CompletableFuture.runAsync(() -> {
          for (int i = 0; i < 100_000; i++) {
            aggregate.apply(toSecond);
            aggregate.apply(toFirst);
          }
        });

    Set<Long> totals = new HashSet<>();
    while (!changes.isDone()) {
      totals.add(aggregate.counts().values().stream().mapToLong(Long::longValue).sum());
    }

    assertThat(totals).containsExactly(1L);
  }

  @Test
  void keepsTheVoteThatCountsForEachParticipant() {
    aggregate.apply(vote(alice, "1"));
    Vote latest = vote(alice, "2");
    aggregate.apply(latest);

    assertThat(aggregate.votes()).isEqualTo(Map.of(alice, latest));
  }

  @Test
  void startsEmpty() {
    assertThat(aggregate.counts()).isEmpty();
    assertThat(aggregate.votes()).isEmpty();
  }

  private static Vote vote(UUID participant, String choice) {
    return new Vote(
        UUID.randomUUID(),
        UUID.randomUUID(),
        InteractionKind.POLL,
        participant,
        choice,
        Instant.now());
  }
}
