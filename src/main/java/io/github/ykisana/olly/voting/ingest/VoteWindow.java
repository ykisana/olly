package io.github.ykisana.olly.voting.ingest;

import io.github.ykisana.olly.session.InteractionKind;
import java.time.Instant;
import java.util.UUID;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.PersistenceCreator;
import org.springframework.data.annotation.Version;
import org.springframework.data.relational.core.mapping.Table;

/** Where an opened interaction's votes start in the log, and whether its result is due. */
@Table("vote_windows")
public class VoteWindow {
  @Id private final UUID interactionId;
  private final UUID tenantId;
  private final UUID sessionId;
  private final InteractionKind kind;

  /** JSON array of the choices offered. */
  private final String choices;

  private final String correctChoice;

  /** What {@link VoteLog#open} returned. */
  private final String logStart;

  private State state;
  private final Instant openedAt;
  private Instant closedAt;
  private Instant dueAt;
  @Version private Integer version;

  @PersistenceCreator
  VoteWindow(
      UUID interactionId,
      UUID tenantId,
      UUID sessionId,
      InteractionKind kind,
      String choices,
      String correctChoice,
      String logStart,
      State state,
      Instant openedAt,
      Instant closedAt,
      Instant dueAt,
      Integer version) {
    this.interactionId = interactionId;
    this.tenantId = tenantId;
    this.sessionId = sessionId;
    this.kind = kind;
    this.choices = choices;
    this.correctChoice = correctChoice;
    this.logStart = logStart;
    this.state = state;
    this.openedAt = openedAt;
    this.closedAt = closedAt;
    this.dueAt = dueAt;
    this.version = version;
  }

  void close(Instant closedAt, Instant dueAt) {
    this.state = State.CLOSED;
    this.closedAt = closedAt;
    this.dueAt = dueAt;
  }

  void finish(State state) {
    this.state = state;
  }

  public UUID getInteractionId() {
    return interactionId;
  }

  public UUID getTenantId() {
    return tenantId;
  }

  public UUID getSessionId() {
    return sessionId;
  }

  public InteractionKind getKind() {
    return kind;
  }

  public String getChoices() {
    return choices;
  }

  public String getCorrectChoice() {
    return correctChoice;
  }

  public String getLogStart() {
    return logStart;
  }

  State getState() {
    return state;
  }

  public Instant getOpenedAt() {
    return openedAt;
  }

  public Instant getClosedAt() {
    return closedAt;
  }

  enum State {
    OPEN,
    /** Closed, with its result due once the grace period is over. */
    CLOSED,
    FINAL,
    /** Closed without a result, because votes were lost. */
    UNAVAILABLE
  }
}
