package io.github.ykisana.olly.voting.tally;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.test.scheduler.VirtualTimeScheduler;
import tools.jackson.databind.json.JsonMapper;

class TallyFeedTests {
  private static final UUID INTERACTION = UUID.randomUUID();

  private final TestPubSub pubSub = new TestPubSub();
  private final TallyView view = new InMemoryTallyView();
  private final JsonMapper json = JsonMapper.builder().build();
  private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
  private final VirtualTimeScheduler time = VirtualTimeScheduler.create();
  private final TallyFeed feed = new TallyFeed(pubSub, view, json, meters, time);

  @Test
  void emitsTheStoredSnapshotThenEachPublishedOne() {
    view.put(snapshot(1));
    Recorder recorder = new Recorder(Long.MAX_VALUE);
    feed.follow(INTERACTION).subscribe(recorder);

    publish(snapshot(2));
    publish(snapshot(3));

    assertThat(recorder.seqs()).containsExactly(1L, 2L, 3L);
  }

  @Test
  void showsASnapshotWhoseMessageGotLost() {
    view.put(snapshot(1));
    Recorder recorder = new Recorder(Long.MAX_VALUE);
    feed.follow(INTERACTION).subscribe(recorder);

    view.put(snapshot(2));
    time.advanceTimeBy(TallyFeed.CHECK_INTERVAL);

    assertThat(recorder.seqs()).containsExactly(1L, 2L);
  }

  @Test
  @Timeout(30)
  void aBusyFeedSkipsSnapshotsAndHoldsUpNothingElse() {
    TallyFeed busyFeed = new TallyFeed(pubSub, view, json, meters);
    CountDownLatch sent = new CountDownLatch(1);
    List<Long> busy = new CopyOnWriteArrayList<>();
    busyFeed
        .follow(INTERACTION)
        .subscribe(snapshot -> {
          waitFor(sent);
          busy.add(snapshot.seq());
        });
    UUID other = UUID.randomUUID();
    Recorder quick = new Recorder(Long.MAX_VALUE);
    busyFeed.follow(other).subscribe(quick);

    for (long seq = 1; seq <= 10; seq++) {
      publish(snapshot(seq));
    }
    publish(new TallySnapshot(other, 1, Map.of()));

    await().untilAsserted(() -> assertThat(quick.seqs()).containsExactly(1L));
    sent.countDown();
    await().untilAsserted(() -> assertThat(busy).endsWith(10L));
    assertThat(busy).hasSizeLessThan(5);
  }

  @Test
  void waitsForTheFirstSnapshotWhenNoneIsStored() {
    Recorder recorder = new Recorder(Long.MAX_VALUE);
    feed.follow(INTERACTION).subscribe(recorder);

    assertThat(recorder.seqs()).isEmpty();
    publish(snapshot(1));
    assertThat(recorder.seqs()).containsExactly(1L);
  }

  @Test
  void dropsSnapshotsNoNewerThanOneAlreadyEmitted() {
    view.put(snapshot(5));
    Recorder recorder = new Recorder(Long.MAX_VALUE);
    feed.follow(INTERACTION).subscribe(recorder);

    publish(snapshot(4));
    publish(snapshot(5));
    publish(snapshot(6));

    assertThat(recorder.seqs()).containsExactly(5L, 6L);
  }

  @Test
  void slowSubscriberSkipsToTheNewestSnapshot() {
    view.put(snapshot(1));
    Recorder recorder = new Recorder(1);
    feed.follow(INTERACTION).subscribe(recorder);

    publish(snapshot(2));
    publish(snapshot(3));
    publish(snapshot(4));
    recorder.request(1);
    publish(snapshot(5));

    assertThat(recorder.seqs()).containsExactly(1L, 4L);
    recorder.request(1);
    assertThat(recorder.seqs()).containsExactly(1L, 4L, 5L);
    assertThat(meters.get("olly.tally.snapshots.skipped").counter().count()).isEqualTo(2);
  }

  @Test
  void countsViewersWhoComeAndGo() {
    Recorder recorder = new Recorder(Long.MAX_VALUE);
    feed.follow(INTERACTION).subscribe(new Recorder(Long.MAX_VALUE));
    feed.follow(INTERACTION).subscribe(recorder);
    recorder.cancel();

    assertThat(meters.get("olly.tally.viewers").gauge().value()).isEqualTo(1);
    assertThat(meters.get("olly.tally.viewers.connected").counter().count()).isEqualTo(2);
  }

  @Test
  void anOlderSnapshotDoesNotReplaceANewerOneStillWaiting() {
    view.put(snapshot(1));
    Recorder recorder = new Recorder(1);
    feed.follow(INTERACTION).subscribe(recorder);

    publish(snapshot(5));
    publish(snapshot(4));
    recorder.request(1);

    assertThat(recorder.seqs()).containsExactly(1L, 5L);
  }

  @Test
  void unsubscribesWhenCancelled() {
    Recorder recorder = new Recorder(Long.MAX_VALUE);
    feed.follow(INTERACTION).subscribe(recorder);
    assertThat(pubSub.listeners(TallySnapshot.channel(INTERACTION))).hasSize(1);

    recorder.cancel();

    assertThat(pubSub.listeners(TallySnapshot.channel(INTERACTION))).isEmpty();
  }

  @Test
  void viewersWhoComeAndGoAtTheSameTimeDoNotDisturbEachOther() {
    TallyFeed busyFeed = new TallyFeed(pubSub, view, json, meters);
    List<Throwable> errors = new CopyOnWriteArrayList<>();
    try (ExecutorService visitors = Executors.newVirtualThreadPerTaskExecutor()) {
      for (int visitor = 0; visitor < 8; visitor++) {
        visitors.execute(() -> {
          for (int visit = 0; visit < 2_000; visit++) {
            busyFeed.follow(INTERACTION).subscribe(_ -> {}, errors::add).dispose();
          }
        });
      }
    }

    assertThat(errors).isEmpty();
    assertThat(pubSub.listeners(TallySnapshot.channel(INTERACTION))).isEmpty();
  }

  @Test
  void completesEveryFeedWhenStopped() {
    feed.start();
    Recorder recorder = new Recorder(Long.MAX_VALUE);
    feed.follow(INTERACTION).subscribe(recorder);

    feed.stop();

    assertThat(recorder.completed).isTrue();
    assertThat(pubSub.listeners(TallySnapshot.channel(INTERACTION))).isEmpty();
  }

  @Test
  void followsAgainOnceRestarted() {
    feed.start();
    feed.stop();
    feed.start();
    Recorder recorder = new Recorder(Long.MAX_VALUE);
    feed.follow(INTERACTION).subscribe(recorder);

    publish(snapshot(1));

    assertThat(recorder.completed).isFalse();
    assertThat(recorder.seqs()).containsExactly(1L);
  }

  private void publish(TallySnapshot snapshot) {
    pubSub.publish(
        TallySnapshot.channel(snapshot.interactionId()), json.writeValueAsBytes(snapshot));
  }

  private static void waitFor(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  private static TallySnapshot snapshot(long seq) {
    return new TallySnapshot(INTERACTION, seq, Map.of("1", seq));
  }

  /** Requests a set number of snapshots up front, then more only when told to. */
  private static final class Recorder extends BaseSubscriber<TallySnapshot> {
    private final long initialRequest;
    private final List<TallySnapshot> received = new CopyOnWriteArrayList<>();
    private volatile boolean completed;

    Recorder(long initialRequest) {
      this.initialRequest = initialRequest;
    }

    @Override
    protected void hookOnSubscribe(Subscription subscription) {
      request(initialRequest);
    }

    @Override
    protected void hookOnNext(TallySnapshot snapshot) {
      received.add(snapshot);
    }

    @Override
    protected void hookOnComplete() {
      completed = true;
    }

    List<Long> seqs() {
      return received.stream().map(TallySnapshot::seq).toList();
    }
  }

  private static final class TestPubSub implements PubSub {
    private final Map<String, Set<Consumer<byte[]>>> listeners = new ConcurrentHashMap<>();

    @Override
    public void publish(String channel, byte[] payload) {
      listeners(channel).forEach(listener -> listener.accept(payload));
    }

    @Override
    public Subscription subscribe(String channel, Consumer<byte[]> listener) {
      listeners.computeIfAbsent(channel, _ -> ConcurrentHashMap.newKeySet()).add(listener);
      return () -> listeners(channel).remove(listener);
    }

    Set<Consumer<byte[]>> listeners(String channel) {
      return listeners.getOrDefault(channel, Set.of());
    }
  }
}
