package io.github.ykisana.olly.room;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.Ids;
import io.github.ykisana.olly.identity.TenantContext;
import io.github.ykisana.olly.room.routing.RoomRouter;
import io.github.ykisana.olly.room.state.RoomSnapshot;
import io.github.ykisana.olly.room.state.RoomStateStore;
import io.github.ykisana.olly.session.Session;
import io.github.ykisana.olly.session.SessionNotFoundException;
import io.github.ykisana.olly.session.SessionService;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Application service for opening rooms, joining by code, resuming seats and sending inputs. */
@Service
public class RoomService {
  private static final Duration ANSWER_TIMEOUT = Duration.ofSeconds(15);

  private final SessionService sessions;
  private final RoomGames games;
  private final RoomRouter router;
  private final RoomStateStore stateStore;
  private final RoomCommandTracker tracker;
  private final TenantContext tenants;
  private final JsonMapper json;
  private final Clock clock;
  private final ObservationRegistry observations;

  RoomService(
      SessionService sessions,
      RoomGames games,
      RoomRouter router,
      RoomStateStore stateStore,
      RoomCommandTracker tracker,
      TenantContext tenants,
      JsonMapper json,
      Clock clock,
      ObservationRegistry observations) {
    this.sessions = sessions;
    this.games = games;
    this.router = router;
    this.stateStore = stateStore;
    this.tracker = tracker;
    this.tenants = tenants;
    this.json = json;
    this.clock = clock;
    this.observations = observations;
  }

  /**
   * Opens an authoritative room for an open session whose kind has a registered {@link RoomGame}.
   */
  public OpenedRoom openForSession(UUID sessionId) {
    return openForSession(sessionId, null);
  }

  /**
   * @param chosenToken makes a repeated request return the same room, or null for a new token
   */
  public OpenedRoom openForSession(UUID sessionId, String chosenToken) {
    String hostToken = RoomTokens.require(chosenToken);
    UUID roomId = RoomTokens.id(sessionId, hostToken);
    Session session =
        sessions.find(sessionId).orElseThrow(() -> new SessionNotFoundException(sessionId));
    if (session.getState() != Session.State.OPEN) {
      throw new RoomStateException("Session " + sessionId + " is closed.");
    }
    games.require(session.getKind());
    if (stateStore
        .findBySessionId(sessionId)
        .filter(room -> !room.roomId().equals(roomId))
        .isPresent()) {
      throw new RoomStateException("Session " + sessionId + " already has an active room.");
    }

    String tokenHash = RoomTokens.hash(hostToken);
    RoomCommand command =
        RoomCommand.open(
            Ids.newId(),
            session.getId(),
            session.getTenantId(),
            session.getKind().id(),
            tokenHash,
            clock.instant());
    RoomCommandTracker.Outcome outcome = dispatchWithNewToken(roomId, command, tokenHash);
    return new OpenedRoom(
        roomId,
        session.getId(),
        session.getJoinCode(),
        session.getKind(),
        hostToken,
        outcome.version(),
        outcome.nextDeadline(),
        outcome.view());
  }

  /** Returns public metadata for a room in the current tenant. */
  public Optional<RoomSummary> find(UUID roomId) {
    UUID tenantId = tenants.currentTenantId();
    return stateStore
        .find(roomId)
        .filter(snapshot -> snapshot.tenantId().equals(tenantId))
        .map(this::toSummary);
  }

  /** Returns public metadata for a session's active room in the current tenant. */
  public Optional<RoomSummary> findBySessionId(UUID sessionId) {
    UUID tenantId = tenants.currentTenantId();
    return stateStore
        .findBySessionId(sessionId)
        .filter(snapshot -> snapshot.tenantId().equals(tenantId))
        .map(this::toSummary);
  }

  /** Joins an active room via its session join code and issues a participant resume token. */
  public JoinedRoom joinByCode(String joinCode, String displayName) {
    return joinByCode(joinCode, displayName, null);
  }

  /**
   * @param chosenToken makes a repeated request return the same seat, or null for a new token
   */
  public JoinedRoom joinByCode(String joinCode, String displayName, String chosenToken) {
    String resumeToken = RoomTokens.require(chosenToken);
    if (joinCode == null || joinCode.isBlank()) {
      throw new IllegalArgumentException("Join code must not be blank.");
    }
    Session session =
        sessions
            .findByJoinCode(joinCode.strip())
            .orElseThrow(() ->
                new RoomNotFoundException(
                    "No open room matches join code '" + joinCode.strip() + "'."));
    RoomSnapshot snapshot =
        stateStore
            .findBySessionId(session.getId())
            .filter(room -> room.tenantId().equals(session.getTenantId()))
            .orElseThrow(() ->
                new RoomNotFoundException(
                    "No active room matches join code '" + joinCode.strip() + "'."));

    Participant validated =
        new Participant(
            RoomTokens.id(snapshot.roomId(), resumeToken), displayName, clock.instant());
    String tokenHash = RoomTokens.hash(resumeToken);
    if (chosenToken != null) {
      RoomEnvelope room = json.readValue(snapshot.state(), RoomEnvelope.class);
      if (room.isHost(tokenHash)) {
        throw new IllegalArgumentException("The host's token can't take a seat too.");
      }
      if (room.participant(validated.id()).isPresent()) {
        return seat(snapshot.roomId(), resumeToken);
      }
    }
    RoomCommand command =
        RoomCommand.join(
            Ids.newId(),
            session.getTenantId(),
            validated.id(),
            validated.displayName(),
            tokenHash,
            validated.joinedAt());
    RoomCommandTracker.Outcome outcome =
        dispatchWithNewToken(snapshot.roomId(), command, tokenHash);
    if (chosenToken != null) {
      // An equal request may have been faster, with another name.
      return seat(snapshot.roomId(), resumeToken);
    }
    return new JoinedRoom(
        snapshot.roomId(),
        snapshot.sessionId(),
        validated.id(),
        validated.displayName(),
        resumeToken,
        outcome.version(),
        outcome.nextDeadline(),
        outcome.view());
  }

  private JoinedRoom seat(UUID roomId, String resumeToken) {
    ResumedRoom seat = resume(roomId, resumeToken);
    return new JoinedRoom(
        seat.roomId(),
        seat.sessionId(),
        seat.participantId(),
        seat.displayName(),
        resumeToken,
        seat.version(),
        seat.nextDeadline(),
        seat.view());
  }

  /**
   * Reconnects a host or participant to a room using their token and returns their current view.
   */
  public ResumedRoom resume(UUID roomId, String token) {
    RoomSnapshot snapshot = requireInTenant(roomId);
    RoomEnvelope envelope = json.readValue(snapshot.state(), RoomEnvelope.class);
    Viewer viewer = envelope.resolveActor(RoomTokens.hash(token));
    JsonNode view = views(snapshot, envelope).apply(viewer);
    UUID participantId = null;
    String displayName = null;
    if (viewer instanceof Viewer.Player player) {
      participantId = player.participantId();
      displayName =
          envelope
              .participant(participantId)
              .map(RoomEnvelope.StoredParticipant::displayName)
              .orElse(null);
    }
    return new ResumedRoom(
        snapshot.roomId(),
        snapshot.sessionId(),
        viewer,
        participantId,
        displayName,
        snapshot.version(),
        envelope.gameDeadline(snapshot),
        view);
  }

  /** Resolves a viewer for a room token, for authenticated connections such as WebSockets. */
  public AuthenticatedViewer authenticate(UUID roomId, String token) {
    RoomSnapshot snapshot = requireInTenant(roomId);
    RoomEnvelope envelope = json.readValue(snapshot.state(), RoomEnvelope.class);
    return new AuthenticatedViewer(
        envelope.resolveActor(RoomTokens.hash(token)), snapshot.version());
  }

  /** Reads the room's newest version for viewers who are already authenticated. */
  public Optional<RoomProjection> project(UUID roomId) {
    return stateStore
        .find(roomId)
        .map(snapshot -> {
          RoomEnvelope envelope = json.readValue(snapshot.state(), RoomEnvelope.class);
          return new RoomProjection(
              snapshot.roomId(),
              snapshot.version(),
              envelope.gameDeadline(snapshot),
              views(snapshot, envelope));
        });
  }

  /** Returns the current personalized view for a caller authenticated by room token. */
  public RoomViewSnapshot view(UUID roomId, String token) {
    RoomSnapshot snapshot = requireInTenant(roomId);
    RoomEnvelope envelope = json.readValue(snapshot.state(), RoomEnvelope.class);
    Viewer viewer = envelope.resolveActor(RoomTokens.hash(token));
    return new RoomViewSnapshot(
        snapshot.roomId(),
        snapshot.version(),
        envelope.gameDeadline(snapshot),
        views(snapshot, envelope).apply(viewer));
  }

  /** Routes a host or participant input to the room's authoritative owner. */
  public RoomViewSnapshot submitInput(
      UUID roomId, String token, UUID inputId, String kind, JsonNode payload) {
    if (inputId == null) {
      throw new IllegalArgumentException("inputId must not be null.");
    }
    if (kind == null || kind.isBlank()) {
      throw new IllegalArgumentException("Input kind must not be blank.");
    }
    RoomSnapshot snapshot = requireInTenant(roomId);
    String tokenHash = RoomTokens.hash(token);
    RoomCommand command =
        RoomCommand.input(
            Ids.newId(),
            snapshot.tenantId(),
            inputId,
            tokenHash,
            kind.strip(),
            payload,
            clock.instant());
    RoomCommandTracker.Outcome outcome = dispatch(roomId, command);
    return new RoomViewSnapshot(roomId, outcome.version(), outcome.nextDeadline(), outcome.view());
  }

  /**
   * Sends a command that hands out a token. If the room has the token although the command seems to
   * have failed, only the answer got lost. The caller still needs the token, because nobody else
   * could ever use it.
   */
  private RoomCommandTracker.Outcome dispatchWithNewToken(
      UUID roomId, RoomCommand command, String tokenHash) {
    try {
      return dispatch(roomId, command);
    } catch (RoomStateException e) {
      try {
        RoomSnapshot snapshot = stateStore.find(roomId).orElseThrow(() -> e);
        RoomEnvelope envelope = json.readValue(snapshot.state(), RoomEnvelope.class);
        Viewer viewer = envelope.resolveActor(tokenHash);
        return new RoomCommandTracker.Outcome(
            roomId,
            snapshot.sessionId(),
            snapshot.version(),
            envelope.gameDeadline(snapshot),
            views(snapshot, envelope).apply(viewer));
      } catch (InvalidRoomTokenException | DependencyUnavailableException _) {
        throw e;
      }
    }
  }

  private RoomCommandTracker.Outcome dispatch(UUID roomId, RoomCommand command) {
    String type = command.type().name().toLowerCase();
    return Observation.createNotStarted("olly.rooms.command", observations)
        .contextualName("room " + type)
        .lowCardinalityKeyValue("type", type)
        .observe(() -> sendAndAwait(roomId, command));
  }

  private RoomCommandTracker.Outcome sendAndAwait(UUID roomId, RoomCommand command) {
    Instant expiresAt = clock.instant().plus(ANSWER_TIMEOUT);
    RoomCommand routed = command.awaitedBy(tracker.nodeId(), expiresAt);
    CompletableFuture<RoomCommandTracker.Outcome> future = tracker.register(routed.commandId());
    try {
      router.route(roomId, json.writeValueAsBytes(routed));
      return tracker.await(
          routed.commandId(), future, Duration.between(clock.instant(), expiresAt));
    } catch (DependencyUnavailableException e) {
      throw RoomCommandTracker.unanswered(e);
    } finally {
      tracker.cancel(routed.commandId());
    }
  }

  private RoomSnapshot requireInTenant(UUID roomId) {
    UUID tenantId = tenants.currentTenantId();
    return stateStore
        .find(roomId)
        .filter(snapshot -> snapshot.tenantId().equals(tenantId))
        .orElseThrow(() -> new RoomNotFoundException(roomId));
  }

  private RoomSummary toSummary(RoomSnapshot snapshot) {
    RoomEnvelope envelope = json.readValue(snapshot.state(), RoomEnvelope.class);
    return new RoomSummary(
        snapshot.roomId(),
        snapshot.sessionId(),
        snapshot.kind(),
        snapshot.version(),
        envelope.participants().size(),
        envelope.gameDeadline(snapshot));
  }

  @SuppressWarnings("unchecked")
  private <S> Function<Viewer, JsonNode> views(RoomSnapshot snapshot, RoomEnvelope envelope) {
    RoomGame<S> game = (RoomGame<S>) games.require(snapshot.kind());
    S state = game.deserialize(envelope.gameState());
    return viewer -> game.view(state, viewer);
  }
}
