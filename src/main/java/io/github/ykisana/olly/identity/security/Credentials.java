package io.github.ykisana.olly.identity.security;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.identity.ApiKeyService;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.ApiKeyPrincipal;
import io.github.ykisana.olly.identity.ParticipantTokenService;
import java.util.Optional;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;

/** Finds out whose API key or JWT it is, if it's valid now. */
@Component
class Credentials {
  private final boolean apiKeysEnabled;
  private final ApiKeyService apiKeys;
  private final ParticipantTokenService participantTokens;
  private final ExternalJwtVerifier externalJwt;

  Credentials(
      OllyProperties olly,
      ApiKeyService apiKeys,
      ParticipantTokenService participantTokens,
      ExternalJwtVerifier externalJwt) {
    this.apiKeysEnabled = olly.auth().apiKey().enabled();
    this.apiKeys = apiKeys;
    this.participantTokens = participantTokens;
    this.externalJwt = externalJwt;
  }

  boolean apiKeysEnabled() {
    return apiKeysEnabled;
  }

  static boolean isApiKey(String token) {
    return token.startsWith(ApiKeyService.KEY_PREFIX);
  }

  /**
   * @throws DependencyUnavailableException if the database that knows can't be reached
   */
  Optional<AuthenticatedPrincipal> verify(String token) {
    try {
      return find(token);
    } catch (DataAccessResourceFailureException
        | CannotCreateTransactionException
        | TransactionSystemException e) {
      throw new DependencyUnavailableException("Couldn't verify a credential", e);
    }
  }

  private Optional<AuthenticatedPrincipal> find(String token) {
    if (isApiKey(token)) {
      return apiKeysEnabled
          ? apiKeys
              .authenticate(token)
              .map(key -> new ApiKeyPrincipal(key.tenantId(), key.keyId(), key.name()))
          : Optional.empty();
    }
    return participantTokens
        .verify(token)
        .map(AuthenticatedPrincipal.class::cast)
        .or(() -> externalJwt.verify(token));
  }
}
