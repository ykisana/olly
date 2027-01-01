package io.github.ykisana.olly.voting.tally;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class FinishedInteractionsTests {
  private final TallyView view = new InMemoryTallyView();
  private final FinishedInteractions finished = new FinishedInteractions(view);

  @Test
  void tellsWhichInteractionsHaveTheirFinalCountsOnceItHasLookedThemUp() {
    UUID live = UUID.randomUUID();
    UUID done = UUID.randomUUID();
    UUID unknown = UUID.randomUUID();
    view.put(new TallySnapshot(live, 7, Map.of("a", 6L)));
    view.put(new TallySnapshot(done, TallySnapshot.FINAL_SEQ, Map.of("a", 6L)));

    assertThat(List.of(live, done, unknown)).noneMatch(finished);
    finished.lookUp();

    assertThat(List.of(live, done, unknown)).filteredOn(finished).containsExactly(done);
  }
}
