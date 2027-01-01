package io.github.ykisana.olly.voting.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.realtime.drain.ConnectionDrain;
import io.github.ykisana.olly.session.InteractionNotFoundException;
import io.github.ykisana.olly.voting.tally.TallyService;
import io.github.ykisana.olly.voting.tally.TallySnapshot;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.time.Duration;
import java.util.Comparator;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Signal;

@ConditionalOnRole(Role.GATEWAY)
@Tag(name = "Voting")
@RestController
@RequestMapping("/api/{version}")
class TallyStreamController {
  private static final Duration HEARTBEAT_INTERVAL = Duration.ofSeconds(15);

  private final TallyService tallies;
  private final ConnectionDrain drain;

  TallyStreamController(TallyService tallies, ConnectionDrain drain) {
    this.tallies = tallies;
    this.drain = drain;
  }

  @GetMapping(
      path = "/interactions/{interactionId}/tally/stream",
      version = "v1",
      produces = MediaType.TEXT_EVENT_STREAM_VALUE)
  @ApiResponse(
      responseCode = "200",
      content =
          @Content(array = @ArraySchema(schema = @Schema(implementation = TallySnapshot.class))))
  Flux<ServerSentEvent<TallySnapshot>> streamTally(@PathVariable UUID interactionId) {
    return withHeartbeats(tallies.updates(interactionId)).takeUntilOther(drain.departure());
  }

  /**
   * Adds a comment every so often, which clients ignore. A viewer who left is only noticed when
   * something is sent, and counts may never change again.
   */
  static Flux<ServerSentEvent<TallySnapshot>> withHeartbeats(Flux<TallySnapshot> snapshots) {
    Flux<ServerSentEvent<TallySnapshot>> events =
        snapshots.map(snapshot -> ServerSentEvent.builder(snapshot).build());
    Flux<ServerSentEvent<TallySnapshot>> heartbeats =
        Flux.interval(HEARTBEAT_INTERVAL)
            .onBackpressureDrop()
            .map(_ -> ServerSentEvent.<TallySnapshot>builder().comment("").build());
    // As a signal, the end of the snapshots ends the heartbeats too. Fetching one event at a time
    // leaves the rest to the feed, which keeps only the newest one waiting.
    return Flux.mergePriority(
            1,
            Comparator.comparing(TallyStreamController::isHeartbeat),
            events.materialize(),
            heartbeats.materialize())
        .dematerialize();
  }

  private static boolean isHeartbeat(Signal<ServerSentEvent<TallySnapshot>> signal) {
    return signal.isOnNext() && signal.get().comment() != null;
  }

  @ExceptionHandler(InteractionNotFoundException.class)
  ProblemDetail notFound(InteractionNotFoundException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    problem.setTitle("Interaction not found");
    return problem;
  }
}
