package io.github.ykisana.olly.voting.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.ykisana.olly.session.InteractionKind;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public abstract class VoteLogContract {
  protected VoteLog log;

  protected abstract VoteLog createVoteLog();

  @BeforeEach
  void setUp() {
    log = createVoteLog();
  }

  @Test
  void replaysEveryVoteInEachParticipantsOrder() {
    UUID interaction = UUID.randomUUID();
    String start = log.open(interaction);
    List<UUID> participants = Stream.generate(UUID::randomUUID).limit(20).toList();
    List<Vote> votes =
        IntStream.range(0, 200)
            .mapToObj(i -> vote(interaction, participants.get(i % 20), "choice-" + i))
            .toList();

    votes.forEach(log::append);

    List<Vote> replayed = replay(interaction, start);
    assertThat(replayed).containsExactlyInAnyOrderElementsOf(votes);
    assertThat(participants)
        .allSatisfy(participant ->
            assertThat(replayed)
                .filteredOn(vote -> vote.participantId().equals(participant))
                .containsExactlyElementsOf(
                    votes.stream()
                        .filter(vote -> vote.participantId().equals(participant))
                        .toList()));
  }

  @Test
  void replaysOnlyTheInteractionsOwnVotes() {
    UUID first = UUID.randomUUID();
    UUID second = UUID.randomUUID();
    UUID unvoted = UUID.randomUUID();
    String firstStart = log.open(first);
    Vote one = vote(first, UUID.randomUUID(), "1");
    log.append(one);
    String secondStart = log.open(second);
    String unvotedStart = log.open(unvoted);
    Vote two = vote(second, one.participantId(), "2");
    Vote three = vote(first, one.participantId(), "3");
    log.append(two);
    log.append(three);

    assertThat(replay(first, firstStart)).containsExactly(one, three);
    assertThat(replay(second, secondStart)).containsExactly(two);
    assertThat(replay(unvoted, unvotedStart)).isEmpty();
  }

  protected List<Vote> replay(UUID interaction, String start) {
    List<Vote> votes = new ArrayList<>();
    log.replay(interaction, start, votes::add);
    return votes;
  }

  protected static Vote vote(UUID interaction, UUID participant, String choice) {
    return new Vote(
        UUID.randomUUID(),
        interaction,
        InteractionKind.POLL,
        participant,
        choice,
        Instant.parse("2026-12-10T12:00:00Z"));
  }
}
