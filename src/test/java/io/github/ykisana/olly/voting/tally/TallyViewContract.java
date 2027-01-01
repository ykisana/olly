package io.github.ykisana.olly.voting.tally;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public abstract class TallyViewContract {

  private TallyView view;

  protected abstract TallyView createTallyView();

  @BeforeEach
  void setUp() {
    view = createTallyView();
  }

  @Test
  void isEmptyForUnknownInteraction() {
    assertThat(view.latest(UUID.randomUUID())).isEmpty();
  }

  @Test
  void returnsTheNewestSnapshot() {
    UUID interaction = UUID.randomUUID();
    view.put(new TallySnapshot(interaction, 1, Map.of("a", 1L)));
    view.put(new TallySnapshot(interaction, 2, Map.of("a", 2L)));

    assertThat(view.latest(interaction)).hasValueSatisfying(s -> assertThat(s.seq()).isEqualTo(2));
  }

  @Test
  void refusesOnlySnapshotsOlderThanTheStoredOne() {
    UUID interaction = UUID.randomUUID();
    TallySnapshot newest = new TallySnapshot(interaction, 10, Map.of("a", 10L));

    assertThat(view.put(newest)).isTrue();
    assertThat(view.put(newest)).isTrue();
    assertThat(view.put(new TallySnapshot(interaction, 9, Map.of("a", 9L)))).isFalse();

    assertThat(view.latest(interaction)).contains(newest);
  }
}
