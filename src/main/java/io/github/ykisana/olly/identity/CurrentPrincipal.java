package io.github.ykisana.olly.identity;

import java.util.Optional;

/** Returns the authenticated principal bound to the current execution, if any. */
public interface CurrentPrincipal {
  Optional<AuthenticatedPrincipal> current();
}
