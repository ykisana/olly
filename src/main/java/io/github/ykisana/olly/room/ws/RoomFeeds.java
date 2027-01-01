package io.github.ykisana.olly.room.ws;

import io.github.ykisana.olly.realtime.pubsub.PubSub;
import io.github.ykisana.olly.room.RoomProjection;
import io.github.ykisana.olly.room.RoomService;
import io.github.ykisana.olly.room.RoomUpdate;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import tools.jackson.databind.json.JsonMapper;

/**
 * Brings each new version of a room to everyone who follows it on this instance. A version is read
 * once for all of them. Every room has its own thread for that, so a slow one doesn't hold up the
 * others, or the answers to inputs that come over the same {@link PubSub}.
 */
final class RoomFeeds {
  private static final Logger logger = LoggerFactory.getLogger(RoomFeeds.class);
  private static final int MAX_RETRIES = 5;
  private static final Duration FIRST_RETRY_DELAY = Duration.ofMillis(100);

  /** How often a room is read without an announcement, in case one got lost. */
  static final Duration CHECK_INTERVAL = Duration.ofSeconds(5);

  private final Map<UUID, Feed> feeds = new ConcurrentHashMap<>();
  private final RoomService rooms;
  private final PubSub pubSub;
  private final JsonMapper json;
  private final Scheduler scheduler;

  RoomFeeds(RoomService rooms, PubSub pubSub, JsonMapper json) {
    this(rooms, pubSub, json, Schedulers.boundedElastic());
  }

  RoomFeeds(RoomService rooms, PubSub pubSub, JsonMapper json, Scheduler scheduler) {
    this.rooms = rooms;
    this.pubSub = pubSub;
    this.json = json;
    this.scheduler = scheduler;
  }

  /**
   * Gives the follower each version that's announced from now on, or a newer one instead. Versions
   * come in order, but one that the follower already knows can come too.
   */
  PubSub.Subscription follow(UUID roomId, Consumer<RoomProjection> follower) {
    while (true) {
      Feed feed = feeds.computeIfAbsent(roomId, Feed::new);
      if (feed.add(follower)) {
        return () -> feed.remove(follower);
      }
    }
  }

  /** One room's followers, from the first one who comes until the last one leaves. */
  private final class Feed {
    private final UUID roomId;
    private final Set<Consumer<RoomProjection>> followers = ConcurrentHashMap.newKeySet();
    private final AtomicLong announced = new AtomicLong();

    /** The announcements that aren't handled yet. A thread is at work unless there are none. */
    private final AtomicInteger waiting = new AtomicInteger();

    private PubSub.Subscription subscription;
    private Disposable checks;
    private volatile boolean ended;
    private long delivered;

    Feed(UUID roomId) {
      this.roomId = roomId;
    }

    /** Returns false if the last follower has just left, so this feed is over. */
    synchronized boolean add(Consumer<RoomProjection> follower) {
      if (ended) {
        return false;
      }
      if (subscription == null) {
        try {
          subscription = pubSub.subscribe(RoomUpdate.channel(roomId), this::onUpdate);
        } catch (RuntimeException e) {
          end();
          throw e;
        }
        checks =
            scheduler.schedulePeriodically(
                this::check,
                CHECK_INTERVAL.toMillis(),
                CHECK_INTERVAL.toMillis(),
                TimeUnit.MILLISECONDS);
      }
      followers.add(follower);
      return true;
    }

    synchronized void remove(Consumer<RoomProjection> follower) {
      if (followers.remove(follower) && followers.isEmpty()) {
        end();
        checks.dispose();
        subscription.close();
      }
    }

    private void end() {
      ended = true;
      feeds.remove(roomId, this);
    }

    private void onUpdate(byte[] payload) {
      announce(json.readValue(payload, RoomUpdate.class).version());
    }

    private void check() {
      try {
        rooms.project(roomId).ifPresent(room -> announce(room.version()));
      } catch (RuntimeException e) {
        logger.debug("Couldn't check the version of room {}; trying again", roomId, e);
      }
    }

    private void announce(long version) {
      announced.accumulateAndGet(version, Math::max);
      if (waiting.getAndIncrement() == 0) {
        Thread.ofVirtual().name("room-feed-" + roomId).start(this::deliver);
      }
    }

    private void deliver() {
      int handled = 1;
      while (handled != 0) {
        deliverNewest();
        handled = waiting.addAndGet(-handled);
      }
    }

    private void deliverNewest() {
      int retries = 0;
      while (delivered < announced.get() && !ended) {
        long wanted = announced.get();
        try {
          rooms.project(roomId).ifPresent(this::show);
        } catch (RuntimeException e) {
          logger.warn("Couldn't read version {} of room {}", wanted, roomId, e);
        }
        if (delivered >= wanted) {
          retries = 0;
        } else if (retries == MAX_RETRIES
            || !pause(FIRST_RETRY_DELAY.multipliedBy(1L << retries))) {
          return;
        } else {
          retries++;
        }
      }
    }

    private void show(RoomProjection room) {
      for (Consumer<RoomProjection> follower : followers) {
        try {
          follower.accept(room);
        } catch (RuntimeException e) {
          logger.warn("Couldn't show version {} of room {}", room.version(), roomId, e);
        }
      }
      delivered = room.version();
    }

    private static boolean pause(Duration delay) {
      try {
        Thread.sleep(delay);
        return true;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }
    }
  }
}
