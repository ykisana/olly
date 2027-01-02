package io.github.ykisana.olly.session;

import io.github.ykisana.olly.Ids;
import io.github.ykisana.olly.Page;
import io.github.ykisana.olly.PageRequest;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.ParticipantPrincipal;
import io.github.ykisana.olly.identity.CurrentPrincipal;
import io.github.ykisana.olly.identity.TenantContext;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Service
public class InteractionService {
  static final int MAX_DEFINITION_LENGTH = 65_536;

  private final InteractionRepository interactions;
  private final InteractionTypes types;
  private final SessionService sessions;
  private final TenantContext tenants;
  private final CurrentPrincipal principals;
  private final JsonMapper json;
  private final ApplicationEventPublisher events;
  private final Clock clock;

  InteractionService(
      InteractionRepository interactions,
      InteractionTypes types,
      SessionService sessions,
      TenantContext tenants,
      CurrentPrincipal principals,
      JsonMapper json,
      ApplicationEventPublisher events,
      Clock clock) {
    this.interactions = interactions;
    this.types = types;
    this.sessions = sessions;
    this.tenants = tenants;
    this.principals = principals;
    this.json = json;
    this.events = events;
    this.clock = clock;
  }

  public Interaction create(UUID sessionId, InteractionKind kind, JsonNode definition) {
    return create(sessionId, kind, definition, null);
  }

  /**
   * Creates a draft, or returns the interaction that an earlier request with the same key created
   * in the session, whatever has become of it since.
   *
   * @param idempotencyKey a UUID, or null to always create one
   * @throws IdempotencyKeyReusedException if that one has another kind or definition
   */
  public Interaction create(
      UUID sessionId, InteractionKind kind, JsonNode definition, String idempotencyKey) {
    UUID key = InvalidIdempotencyKeyException.requireValid(idempotencyKey);
    Optional<Interaction> created = findCreated(sessionId, key);
    if (created.isEmpty()) {
      requireOpenSession(sessionId);
    }
    String stored = json.writeValueAsString(types.require(kind).validate(definition));
    if (stored.length() > MAX_DEFINITION_LENGTH) {
      throw new InvalidInteractionDefinitionException(
          "The definition is longer than " + MAX_DEFINITION_LENGTH + " characters.");
    }
    if (created.isEmpty()) {
      try {
        return interactions.save(
            Interaction.draft(
                Ids.newId(), tenants.currentTenantId(), sessionId, key, kind, stored));
      } catch (RuntimeException e) {
        if (!SessionService.isDuplicateKey(e)) {
          throw e;
        }
        created = findCreated(sessionId, key); // The other request was faster.
      }
    }
    return created
        .filter(same -> same.getKind().equals(kind) && same.getDefinition().equals(stored))
        .orElseThrow(() -> new IdempotencyKeyReusedException(key));
  }

  private Optional<Interaction> findCreated(UUID sessionId, UUID idempotencyKey) {
    return idempotencyKey == null
        ? Optional.empty()
        : interactions.findByTenantIdAndSessionIdAndIdempotencyKey(
            tenants.currentTenantId(), sessionId, idempotencyKey);
  }

  public Optional<Interaction> find(UUID id) {
    return interactions.findByTenantIdAndId(tenants.currentTenantId(), id);
  }

  /** Returns the session's interactions, oldest first. */
  public Page<Interaction> listForSession(UUID sessionId, PageRequest request) {
    sessions.find(sessionId).orElseThrow(() -> new SessionNotFoundException(sessionId));
    List<Interaction> found =
        interactions.findByTenantIdAndSessionIdAndIdGreaterThanOrderById(
            tenants.currentTenantId(), sessionId, request.above(), request.rows());
    return request.page(found, Interaction::getId);
  }

  /** Returns what the session's audience sees: the interaction opened last, if any has been. */
  public Optional<Interaction> findLatest(UUID sessionId) {
    return interactions.findFirstByTenantIdAndSessionIdAndOpenedAtNotNullOrderByOpenedAtDescIdDesc(
        tenants.currentTenantId(), sessionId);
  }

  /**
   * Returns the interaction's definition without what the caller shouldn't see yet: participants
   * get an empty one for a draft, and each kind leaves out what its state doesn't reveal.
   */
  public JsonNode publicDefinition(Interaction interaction) {
    if (interaction.getState() == Interaction.State.DRAFT && !currentCallerIsHost()) {
      return json.createObjectNode();
    }
    JsonNode parsed = json.readTree(interaction.getDefinition());
    return types
        .find(interaction.getKind())
        .map(type -> type.publicDefinition(parsed, interaction.getState()))
        .orElse(parsed);
  }

  private boolean currentCallerIsHost() {
    return principals.current().filter(p -> !(p instanceof ParticipantPrincipal)).isPresent();
  }

  /** Returns the public definition as JSON text. */
  public String publicDefinitionJson(Interaction interaction) {
    return json.writeValueAsString(publicDefinition(interaction));
  }

  @Transactional
  public Interaction open(UUID id) {
    Interaction interaction = require(id);
    requireOpenSession(interaction.getSessionId());
    interaction.open(clock.instant());
    Interaction saved = interactions.save(interaction);
    InteractionType type = types.require(saved.getKind());
    JsonNode definition = json.readTree(saved.getDefinition());
    Set<String> choices = type.choices(definition);
    events.publishEvent(
        new InteractionOpened(
            saved.getId(),
            saved.getSessionId(),
            saved.getTenantId(),
            saved.getKind(),
            choices,
            saved.getOpenedAt(),
            type.correctChoice(definition).orElse(null)));
    return saved;
  }

  @Transactional
  public Interaction close(UUID id) {
    Interaction interaction = require(id);
    interaction.close(clock.instant());
    Interaction saved = interactions.save(interaction);
    events.publishEvent(
        new InteractionClosed(saved.getId(), saved.getTenantId(), saved.getClosedAt()));
    return saved;
  }

  private Interaction require(UUID id) {
    return find(id).orElseThrow(() -> new InteractionNotFoundException(id));
  }

  private Session requireOpenSession(UUID sessionId) {
    Session session =
        sessions.find(sessionId).orElseThrow(() -> new SessionNotFoundException(sessionId));
    if (session.getState() != Session.State.OPEN) {
      throw new InteractionStateException("Session " + sessionId + " is closed.");
    }
    return session;
  }
}
