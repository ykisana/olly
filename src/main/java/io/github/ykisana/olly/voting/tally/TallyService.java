package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.session.Interaction;
import io.github.ykisana.olly.session.InteractionNotFoundException;
import io.github.ykisana.olly.session.InteractionService;
import io.github.ykisana.olly.voting.result.ResultService;
import io.github.ykisana.olly.voting.result.ResultUnavailableException;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

/** Reads live tallies for the current tenant. */
@Service
public class TallyService {
  private final TallyView view;
  private final TallyFeed feed;
  private final InteractionService interactions;
  private final ResultService results;

  TallyService(
      TallyView view, TallyFeed feed, InteractionService interactions, ResultService results) {
    this.view = view;
    this.feed = feed;
    this.interactions = interactions;
    this.results = results;
  }

  /**
   * Returns the newest snapshot of the current tenant's interaction, or empty if the interaction
   * isn't found or hasn't been opened yet.
   */
  public Optional<TallySnapshot> latest(UUID interactionId) {
    return interactions
        .find(interactionId)
        .flatMap(interaction -> finalSnapshot(interaction).or(() -> view.latest(interactionId)));
  }

  /**
   * Streams the current tenant's interaction: the newest snapshot right away if there is one, then
   * each newer one. A subscriber that falls behind skips to the newest snapshot.
   *
   * @throws InteractionNotFoundException if the interaction isn't found
   */
  public Flux<TallySnapshot> updates(UUID interactionId) {
    Interaction interaction =
        interactions
            .find(interactionId)
            .orElseThrow(() -> new InteractionNotFoundException(interactionId));
    Flux<TallySnapshot> live = feed.follow(interactionId);
    // Nothing is newer than the final snapshot, but the stream stays open like any other.
    return finalSnapshot(interaction)
        .map(last -> live.filter(_ -> false).startWith(last))
        .orElse(live);
  }

  /** The counts of the saved result, which outlive the view: a restart can empty that. */
  private Optional<TallySnapshot> finalSnapshot(Interaction interaction) {
    if (interaction.getState() != Interaction.State.CLOSED) {
      return Optional.empty();
    }
    try {
      return results
          .find(interaction.getId())
          .map(result ->
              new TallySnapshot(interaction.getId(), TallySnapshot.FINAL_SEQ, result.counts()));
    } catch (ResultUnavailableException e) {
      return Optional.empty();
    }
  }
}
