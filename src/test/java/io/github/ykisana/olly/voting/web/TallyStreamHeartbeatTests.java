package io.github.ykisana.olly.voting.web;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.ykisana.olly.voting.tally.TallySnapshot;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

class TallyStreamHeartbeatTests {
  private static final Duration WAIT = Duration.ofSeconds(5);

  @Test
  void sendsCommentsWhileCountsDontChange() {
    StepVerifier.withVirtualTime(() ->
            TallyStreamController.withHeartbeats(Flux.just(snapshot(1)).concatWith(Flux.never())))
        .assertNext(event -> assertThat(event.data()).isEqualTo(snapshot(1)))
        .thenAwait(Duration.ofSeconds(30))
        .assertNext(TallyStreamHeartbeatTests::isComment)
        .assertNext(TallyStreamHeartbeatTests::isComment)
        .thenCancel()
        .verify(WAIT);
  }

  @Test
  void endsWithTheSnapshots() {
    StepVerifier.create(TallyStreamController.withHeartbeats(Flux.just(snapshot(1))))
        .expectNextCount(1)
        .expectComplete()
        .verify(WAIT);
  }

  @Test
  void slowViewerStillSkipsToTheNewestSnapshot() {
    Sinks.Many<TallySnapshot> source = Sinks.many().multicast().directBestEffort();

    StepVerifier.create(
            TallyStreamController.withHeartbeats(source.asFlux().onBackpressureLatest()), 0)
        .then(() -> {
          for (int seq = 1; seq <= 100; seq++) {
            source.tryEmitNext(snapshot(seq)).orThrow();
          }
          source.tryEmitComplete().orThrow();
        })
        .thenRequest(Long.MAX_VALUE)
        .recordWith(ArrayList::new)
        .thenConsumeWhile(_ -> true)
        .consumeRecordedWith(events -> {
          assertThat(events).hasSizeLessThan(5);
          assertThat(events).last().extracting(ServerSentEvent::data).isEqualTo(snapshot(100));
        })
        .expectComplete()
        .verify(WAIT);
  }

  @Test
  void heartbeatsDontDelayTheEndForASlowViewer() {
    Sinks.Many<TallySnapshot> source = Sinks.many().multicast().directBestEffort();

    StepVerifier.withVirtualTime(() -> TallyStreamController.withHeartbeats(source.asFlux()), 1)
        .thenAwait(Duration.ofSeconds(15))
        .assertNext(TallyStreamHeartbeatTests::isComment)
        .thenAwait(Duration.ofSeconds(15))
        .thenRequest(1)
        .assertNext(TallyStreamHeartbeatTests::isComment)
        .then(() -> source.tryEmitComplete().orThrow())
        .thenAwait(Duration.ofSeconds(15))
        .thenRequest(1)
        .expectComplete()
        .verify(WAIT);
  }

  private static void isComment(ServerSentEvent<TallySnapshot> event) {
    assertThat(event.comment()).isNotNull();
    assertThat(event.data()).isNull();
  }

  private static TallySnapshot snapshot(long seq) {
    return new TallySnapshot(new UUID(0, 1), seq, Map.of("1", seq));
  }
}
