package io.github.ykisana.olly.voting.graphql;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.voting.tally.TallyService;
import io.github.ykisana.olly.voting.tally.TallySnapshot;
import java.util.UUID;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.stereotype.Controller;

@ConditionalOnRole(Role.API)
@Controller
class TallyGraphQlController {
  private final TallyService tallies;

  TallyGraphQlController(TallyService tallies) {
    this.tallies = tallies;
  }

  @QueryMapping
  TallySnapshot tally(@Argument UUID interactionId) {
    return tallies.latest(interactionId).orElse(null);
  }
}
