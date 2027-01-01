package io.github.ykisana.olly.voting.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.voting.tally.TallyService;
import io.github.ykisana.olly.voting.tally.TallySnapshot;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.ErrorResponseException;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@ConditionalOnRole(Role.API)
@Tag(name = "Voting")
@RestController
@RequestMapping("/api/{version}")
class TallyController {
  private final TallyService tallies;

  TallyController(TallyService tallies) {
    this.tallies = tallies;
  }

  @GetMapping(path = "/interactions/{interactionId}/tally", version = "v1")
  TallySnapshot getTally(@PathVariable UUID interactionId) {
    return tallies.latest(interactionId).orElseThrow(() -> notFound(interactionId));
  }

  private static ErrorResponseException notFound(UUID interactionId) {
    ProblemDetail problem =
        ProblemDetail.forStatusAndDetail(
            HttpStatus.NOT_FOUND,
            "Interaction " + interactionId + " doesn't exist or hasn't been opened.");
    problem.setTitle("Tally not found");
    return new ErrorResponseException(HttpStatus.NOT_FOUND, problem, null);
  }
}
