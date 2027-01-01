package io.github.ykisana.olly.voting.ingest;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.ParticipantPrincipal;
import io.github.ykisana.olly.identity.CurrentPrincipal;
import io.github.ykisana.olly.identity.TenantContext;
import io.github.ykisana.olly.session.InteractionClosed;
import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.voting.stage.InputType;
import io.github.ykisana.olly.voting.stage.Recipes;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.modulith.events.ApplicationModuleListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;

/**
 * Checks votes with their kind's {@link InputType} and appends them to the {@link VoteLog}. Open
 * interactions are tracked from session events, so accepting a vote doesn't read the database.
 */
@Service
public class VoteService {
  /** Other instances may close an interaction, so an entry is only trusted for a moment. */
  private final Cache<UUID, OpenInteraction> open =
      Caffeine.newBuilder().expireAfterWrite(Duration.ofSeconds(1)).maximumSize(10_000).build();

  private final VoteLog log;
  private final Recipes recipes;
  private final VoteWindows windows;
  private final TenantContext tenants;
  private final CurrentPrincipal principals;
  private final Clock clock;
  private final Duration confirmedWithin;
  private final Counter accepted;
  private final Counter notOpen;
  private final Counter invalid;
  private final Counter notConfirmed;
  private final Counter unavailable;
  private final Counter failed;
  private final Timer acceptDuration;

  VoteService(
      VoteLog log,
      Recipes recipes,
      VoteWindows windows,
      TenantContext tenants,
      CurrentPrincipal principals,
      Clock clock,
      OllyProperties olly,
      MeterRegistry meters) {
    this.log = log;
    this.recipes = recipes;
    this.windows = windows;
    this.tenants = tenants;
    this.principals = principals;
    this.clock = clock;
    this.confirmedWithin = olly.voting().closeGrace().dividedBy(2);
    this.accepted =
        Counter.builder("olly.votes.accepted")
            .description("Votes appended to the vote log")
            .register(meters);
    this.notOpen = rejected(meters, "not_open");
    this.invalid = rejected(meters, "invalid");
    this.notConfirmed = rejected(meters, "not_confirmed");
    this.unavailable = rejected(meters, "unavailable");
    this.failed = rejected(meters, "failed");
    this.acceptDuration =
        Timer.builder("olly.votes.accept.duration")
            .description("Time to accept a vote, until it's in the vote log")
            .publishPercentileHistogram()
            .serviceLevelObjectives(Duration.ofMillis(250))
            .maximumExpectedValue(Duration.ofSeconds(30))
            .register(meters);
  }

  private static Counter rejected(MeterRegistry meters, String reason) {
    return Counter.builder("olly.votes.rejected")
        .description("Votes refused, by reason")
        .tag("reason", reason)
        .register(meters);
  }

  /**
   * Accepts a participant's vote. Every call that returns has appended the vote to the log, where
   * the tally counts a repeated vote id only once, so clients can safely retry.
   *
   * <p>A result counts the votes in the log a grace period after the close. A vote stored within
   * half of it is sure to be there, with the other half left for clocks that disagree. A slower one
   * is only sure to be there if the interaction is still open once it's stored.
   *
   * @throws ParticipantMismatchException if a participant JWT votes as another participant
   * @throws InteractionNotOpenException if the interaction isn't open
   * @throws InvalidVoteException if the interaction doesn't accept the choice
   * @throws VoteNotConfirmedException if the vote was stored too late to be sure that it counts
   */
  public void cast(UUID interactionId, UUID voteId, UUID participantId, String choice) {
    if (principals.current().orElse(null) instanceof ParticipantPrincipal authenticated
        && !authenticated.participantId().equals(participantId)) {
      invalid.increment();
      throw new ParticipantMismatchException(authenticated.participantId(), participantId);
    }
    long startedAt = System.nanoTime();
    try {
      store(interactionId, voteId, participantId, choice, startedAt);
    } catch (InteractionNotOpenException e) {
      notOpen.increment();
      throw e;
    } catch (InvalidVoteException e) {
      invalid.increment();
      throw e;
    } catch (VoteNotConfirmedException e) {
      notConfirmed.increment();
      throw e;
    } catch (DependencyUnavailableException | DataAccessResourceFailureException e) {
      unavailable.increment();
      throw e;
    } catch (RuntimeException e) {
      failed.increment();
      throw e;
    }
    accepted.increment();
    acceptDuration.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS);
  }

  private void store(
      UUID interactionId, UUID voteId, UUID participantId, String choice, long startedAt) {
    Instant receivedAt = clock.instant();
    OpenInteraction interaction = open.get(interactionId, this::findOpen);
    if (interaction != null && interaction.hasAnswer()) {
      // Closing shows the answer, so a remembered interaction could take votes from people who saw
      // it.
      interaction = findOpen(interactionId);
    }
    if (interaction == null || !interaction.tenantId().equals(tenants.currentTenantId())) {
      throw new InteractionNotOpenException(interactionId);
    }
    String value = interaction.input().accept(choice, interaction.choices());
    log.append(
        new Vote(voteId, interactionId, interaction.kind(), participantId, value, receivedAt));
    if (!storedInTime(startedAt, receivedAt) && findOpen(interactionId) == null) {
      throw new VoteNotConfirmedException(interactionId, voteId);
    }
  }

  /** Asks both clocks, in case the wall clock was set while the vote was being stored. */
  private boolean storedInTime(long startedAt, Instant receivedAt) {
    return System.nanoTime() - startedAt <= confirmedWithin.toNanos()
        && Duration.between(receivedAt, clock.instant()).compareTo(confirmedWithin) <= 0;
  }

  @ApplicationModuleListener(propagation = Propagation.NOT_SUPPORTED)
  void on(InteractionClosed event) {
    open.invalidate(event.interactionId());
  }

  private OpenInteraction findOpen(UUID interactionId) {
    return windows
        .findOpen(tenants.currentTenantId(), interactionId)
        .map(window ->
            new OpenInteraction(
                window.getTenantId(),
                window.getKind(),
                recipes.require(window.getKind()).input(),
                windows.choices(window),
                window.getCorrectChoice() != null))
        .orElse(null);
  }

  private record OpenInteraction(
      UUID tenantId,
      InteractionKind kind,
      InputType input,
      Set<String> choices,
      boolean hasAnswer) {}
}
