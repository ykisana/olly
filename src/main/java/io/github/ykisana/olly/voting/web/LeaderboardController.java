package io.github.ykisana.olly.voting.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.session.SessionNotFoundException;
import io.github.ykisana.olly.voting.leaderboard.LeaderboardEntry;
import io.github.ykisana.olly.voting.leaderboard.LeaderboardService;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@ConditionalOnRole(Role.API)
@Tag(name = "Voting")
@RestController
@RequestMapping("/api/{version}")
class LeaderboardController {
  private final LeaderboardService leaderboard;

  LeaderboardController(LeaderboardService leaderboard) {
    this.leaderboard = leaderboard;
  }

  @GetMapping(path = "/sessions/{sessionId}/leaderboard", version = "v1")
  List<LeaderboardEntry> getLeaderboard(
      @PathVariable UUID sessionId,
      @RequestParam(defaultValue = "" + LeaderboardService.DEFAULT_LIMIT) int limit) {
    return leaderboard.top(sessionId, limit);
  }

  @ExceptionHandler(SessionNotFoundException.class)
  ProblemDetail sessionNotFound(SessionNotFoundException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    problem.setTitle("Session not found");
    return problem;
  }

  @ExceptionHandler(IllegalArgumentException.class)
  ProblemDetail invalidLimit(IllegalArgumentException e) {
    ProblemDetail problem =
        ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    problem.setTitle("Invalid limit");
    return problem;
  }
}
