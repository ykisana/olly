package io.github.ykisana.olly;

import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

/** People who each do the same thing over and over, all at once, until they're told to stop. */
final class Crowd implements AutoCloseable {
  private static final Duration PAUSE = Duration.ofMillis(50);

  private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
  private final List<AtomicInteger> turns;
  private final List<Future<?>> people;
  private volatile boolean stopping;

  /**
   * @param turn what each person does, given their number from 0
   */
  Crowd(int size, Turn turn) {
    turns = IntStream.range(0, size).mapToObj(_ -> new AtomicInteger()).toList();
    people =
        IntStream.range(0, size)
            .<Future<?>>mapToObj(person ->
                threads.submit(() -> {
                  while (!stopping) {
                    turn.take(person);
                    turns.get(person).incrementAndGet();
                    Thread.sleep(PAUSE);
                  }
                  return null;
                }))
            .toList();
  }

  /** Waits until everyone has started and finished that many more turns. */
  void awaitTurns(int more) {
    List<Integer> before = turns.stream().map(AtomicInteger::get).toList();
    await()
        .atMost(Duration.ofMinutes(2))
        .until(() ->
            people.stream().anyMatch(Future::isDone)
                || IntStream.range(0, before.size())
                    .allMatch(i -> turns.get(i).get() > before.get(i) + more));
    if (people.stream().anyMatch(Future::isDone)) {
      stop();
    }
  }

  int turnsTaken() {
    return turns.stream().mapToInt(AtomicInteger::get).sum();
  }

  /** Lets everyone finish their turn, and fails if one of them couldn't. */
  void stop() {
    stopping = true;
    for (Future<?> person : people) {
      try {
        person.get();
      } catch (Exception e) {
        throw new AssertionError("Someone couldn't finish", e);
      }
    }
  }

  @Override
  public void close() {
    stopping = true;
    threads.shutdownNow();
  }

  @FunctionalInterface
  interface Turn {
    void take(int person) throws Exception;
  }
}
