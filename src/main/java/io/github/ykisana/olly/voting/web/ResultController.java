package io.github.ykisana.olly.voting.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.voting.result.InteractionResult;
import io.github.ykisana.olly.voting.result.ResultService;
import io.github.ykisana.olly.voting.result.ResultUnavailableException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.ErrorResponseException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@ConditionalOnRole(Role.API)
@Tag(name = "Voting")
@RestController
@RequestMapping("/api/{version}")
class ResultController {
  private final ResultService results;

  ResultController(ResultService results) {
    this.results = results;
  }

  @Operation(
      description = "Answers 404 until the result is final, and 410 if there will never be one.")
  @GetMapping(path = "/interactions/{interactionId}/result", version = "v1")
  InteractionResult getResult(@PathVariable UUID interactionId) {
    return results.find(interactionId).orElseThrow(() -> notFound(interactionId));
  }

  @ExceptionHandler(ResultUnavailableException.class)
  ProblemDetail unavailable(ResultUnavailableException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.GONE, e.getMessage());
    problem.setTitle("Result unavailable");
    return problem;
  }

  private static ErrorResponseException notFound(UUID interactionId) {
    ProblemDetail problem =
        ProblemDetail.forStatusAndDetail(
            HttpStatus.NOT_FOUND,
            "Interaction " + interactionId + " doesn't exist or its result isn't final yet.");
    problem.setTitle("Result not found");
    return new ErrorResponseException(HttpStatus.NOT_FOUND, problem, null);
  }
}
