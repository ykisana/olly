package io.github.ykisana.olly.identity.security;

import io.github.ykisana.olly.identity.AuthenticatedPrincipal;
import io.github.ykisana.olly.identity.CurrentPrincipal;
import java.util.Optional;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;

@Component
class SecurityCurrentPrincipal implements CurrentPrincipal {
  @Override
  public Optional<AuthenticatedPrincipal> current() {
    Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
    if (authentication != null
        && authentication.isAuthenticated()
        && authentication.getPrincipal() instanceof AuthenticatedPrincipal principal) {
      return Optional.of(principal);
    }
    return Optional.empty();
  }
}
