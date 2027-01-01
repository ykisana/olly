package io.github.ykisana.olly.voting.ingest;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.session.InteractionClosed;
import io.github.ykisana.olly.session.InteractionOpened;
import io.github.ykisana.olly.voting.ingest.VoteWindow.State;
import io.github.ykisana.olly.voting.stage.Recipes;
import java.time.Clock;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.context.event.EventListener;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/**
 * Tracks every opened interaction from its first possible vote to its result. An interaction opens
 * and closes here in the same transaction as in its session, so no instance can miss either.
 */
@Component
public class VoteWindows {
  private static final TypeReference<Set<String>> CHOICES = new TypeReference<>() {};

  /** Choices never change once an interaction opens. */
  private final Cache<UUID, Set<String>> choices =
      Caffeine.newBuilder().maximumSize(10_000).build();

  private final VoteWindowRepository windows;
  private final VoteLog log;
  private final Recipes recipes;
  private final JsonMapper json;
  private final Clock clock;
  private final Duration grace;

  VoteWindows(
      VoteWindowRepository windows,
      VoteLog log,
      Recipes recipes,
      JsonMapper json,
      Clock clock,
      OllyProperties olly) {
    this.windows = windows;
    this.log = log;
    this.recipes = recipes;
    this.json = json;
    this.clock = clock;
    this.grace = olly.voting().closeGrace();
  }

  /** Runs before the listeners that lock rows, because the log can take seconds to answer. */
  @EventListener
  @Order(0)
  void on(InteractionOpened event) {
    if (recipes.find(event.kind()).isEmpty()) {
      return;
    }
    windows.save(
        new VoteWindow(
            event.interactionId(),
            event.tenantId(),
            event.sessionId(),
            event.kind(),
            json.writeValueAsString(event.choices()),
            event.correctChoice(),
            log.open(event.interactionId()),
            State.OPEN,
            event.openedAt(),
            null,
            null,
            null));
  }

  @EventListener
  void on(InteractionClosed event) {
    windows
        .findById(event.interactionId())
        .ifPresent(window -> {
          window.close(event.closedAt(), event.closedAt().plus(grace));
          windows.save(window);
        });
  }

  /** Takes a closed interaction whose result is due, which no other instance can take meanwhile. */
  @Transactional(propagation = Propagation.MANDATORY)
  public Optional<VoteWindow> takeDue() {
    return windows.lockNextDue(clock.instant());
  }

  /** Records that the interaction's result is saved. */
  @Transactional(propagation = Propagation.MANDATORY)
  public void finish(VoteWindow window) {
    window.finish(State.FINAL);
    windows.save(window);
  }

  /** Records that the interaction will never have a result, because votes were lost. */
  @Transactional(propagation = Propagation.MANDATORY)
  public void giveUp(VoteWindow window) {
    window.finish(State.UNAVAILABLE);
    windows.save(window);
  }

  /** Makes the interaction's result due again after the delay. */
  public void postpone(UUID interactionId, Duration delay) {
    windows.postpone(interactionId, clock.instant().plus(delay));
  }

  /** Whether the tenant's interaction closed without a result, because votes were lost. */
  public boolean isUnavailable(UUID tenantId, UUID interactionId) {
    return windows.existsByTenantIdAndInteractionIdAndState(
        tenantId, interactionId, State.UNAVAILABLE);
  }

  /** The choices the interaction offers, or none if it was never opened for votes. */
  public Set<String> choices(UUID interactionId) {
    Set<String> offered =
        choices.get(interactionId, id -> windows.findById(id).map(this::choices).orElse(null));
    return offered == null ? Set.of() : offered;
  }

  public Set<String> choices(VoteWindow window) {
    return json.readValue(window.getChoices(), CHOICES);
  }

  /** The tenant's interaction, if it's open in the database right now. */
  public Optional<VoteWindow> findOpen(UUID tenantId, UUID interactionId) {
    return windows.findByTenantIdAndInteractionIdAndState(tenantId, interactionId, State.OPEN);
  }
}
