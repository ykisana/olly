package io.github.ykisana.olly.voting.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class InMemoryVoteLogTests extends VoteLogContract {
  private final InMemoryVoteLog inMemory = new InMemoryVoteLog();

  @Override
  protected VoteLog createVoteLog() {
    return inMemory;
  }

  @Test
  void deliversVotesToASubscriberUntilItCloses() {
    UUID interaction = UUID.randomUUID();
    inMemory.open(interaction);
    List<Vote> received = new ArrayList<>();
    Vote vote = vote(interaction, UUID.randomUUID(), "1");

    try (InMemoryVoteLog.Subscription _ = inMemory.subscribe(received::add)) {
      inMemory.append(vote);
    }
    inMemory.append(vote(interaction, UUID.randomUUID(), "1"));

    assertThat(received).containsExactly(vote);
  }

  @Test
  void keepsDeliveringWhenASubscriberFails() {
    UUID interaction = UUID.randomUUID();
    inMemory.open(interaction);
    List<Vote> received = new ArrayList<>();
    inMemory.subscribe(_ -> {
      throw new IllegalStateException("subscriber failed");
    });
    inMemory.subscribe(received::add);
    Vote vote = vote(interaction, UUID.randomUUID(), "1");

    inMemory.append(vote);

    assertThat(received).containsExactly(vote);
  }

  @Test
  void refusesVotesItWouldNotKeep() {
    UUID interaction = UUID.randomUUID();
    String start = inMemory.open(interaction);
    inMemory.release(interaction);

    assertThatThrownBy(() -> inMemory.append(vote(interaction, UUID.randomUUID(), "1")))
        .isInstanceOf(InteractionNotOpenException.class);
    assertThatThrownBy(() -> replay(interaction, start)).isInstanceOf(VotesLostException.class);
  }
}
