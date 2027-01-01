package io.github.ykisana.olly.identity;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/** Creates the API key from the settings, since creating one through the API needs another one. */
@Component
@ConditionalOnRole(Role.API)
class InitialApiKey implements ApplicationRunner {
  private final OllyProperties olly;
  private final ApiKeyService keys;

  InitialApiKey(OllyProperties olly, ApiKeyService keys) {
    this.olly = olly;
    this.keys = keys;
  }

  @Override
  public void run(ApplicationArguments args) {
    String secret = olly.auth().apiKey().initial();
    if (!secret.isEmpty()) {
      keys.createInitial(secret);
    }
  }
}
