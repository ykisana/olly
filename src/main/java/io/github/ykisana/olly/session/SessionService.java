package io.github.ykisana.olly.session;

import io.github.ykisana.olly.Ids;
import io.github.ykisana.olly.identity.TenantContext;
import java.time.Clock;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class SessionService {
  private static final int MAX_JOIN_CODE_ATTEMPTS = 3;

  private final SessionRepository sessions;
  private final SessionTypes types;
  private final JoinCodes joinCodes;
  private final TenantContext tenants;
  private final ApplicationEventPublisher events;
  private final TransactionTemplate transactions;
  private final Clock clock;

  SessionService(
      SessionRepository sessions,
      SessionTypes types,
      JoinCodes joinCodes,
      TenantContext tenants,
      ApplicationEventPublisher events,
      TransactionTemplate transactions,
      Clock clock) {
    this.sessions = sessions;
    this.types = types;
    this.joinCodes = joinCodes;
    this.tenants = tenants;
    this.events = events;
    this.transactions = transactions;
    this.clock = clock;
  }

  public Session create(SessionKind kind) {
    return create(kind, null);
  }

  /**
   * Creates a session, or returns the one that an earlier request with the same key created.
   *
   * @param idempotencyKey a UUID, or null to always create one
   * @throws IdempotencyKeyReusedException if that one has another kind
   */
  public Session create(SessionKind kind, String idempotencyKey) {
    UUID key = InvalidIdempotencyKeyException.requireValid(idempotencyKey);
    types.require(kind);
    UUID tenantId = tenants.currentTenantId();
    RuntimeException duplicate = null;
    for (int attempt = 0; ; attempt++) {
      if (key != null) {
        Optional<Session> created = sessions.findByTenantIdAndIdempotencyKey(tenantId, key);
        if (created.isPresent()) {
          return created
              .filter(session -> session.getKind().equals(kind))
              .orElseThrow(() -> new IdempotencyKeyReusedException(key));
        }
      }
      if (attempt == MAX_JOIN_CODE_ATTEMPTS) {
        throw duplicate;
      }
      Session session = Session.open(Ids.newId(), tenantId, joinCodes.next(), key, kind);
      try {
        return transactions.execute(_ -> {
          Session saved = sessions.save(session);
          events.publishEvent(
              new SessionCreated(
                  saved.getId(),
                  saved.getTenantId(),
                  saved.getKind(),
                  saved.getJoinCode(),
                  saved.getCreatedAt()));
          return saved;
        });
      } catch (RuntimeException e) {
        if (!isDuplicateKey(e)) {
          throw e;
        }
        duplicate = e;
      }
    }
  }

  public Optional<Session> find(UUID id) {
    return sessions.findByTenantIdAndId(tenants.currentTenantId(), id);
  }

  public Optional<Session> findByJoinCode(String joinCode) {
    return sessions.findByTenantIdAndLiveJoinCode(
        tenants.currentTenantId(), joinCode.toUpperCase(Locale.ROOT));
  }

  @Transactional
  public Session close(UUID id) {
    Session session = find(id).orElseThrow(() -> new SessionNotFoundException(id));
    session.close(clock.instant());
    Session saved = sessions.save(session);
    events.publishEvent(
        new SessionClosed(
            saved.getId(), saved.getTenantId(), saved.getKind(), saved.getClosedAt()));
    return saved;
  }

  static boolean isDuplicateKey(Throwable e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      if (cause instanceof DuplicateKeyException) {
        return true;
      }
    }
    return false;
  }
}
