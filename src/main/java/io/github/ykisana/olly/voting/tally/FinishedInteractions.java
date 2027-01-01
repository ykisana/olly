package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Tells the thread that counts votes which interactions it can forget, without making it wait: an
 * interaction counts as unfinished until it has been looked up. One is finished when the view has
 * its result's snapshot, which no live count can replace. One that never gets a result stays.
 */
@ConditionalOnRole(Role.CORE)
@ConditionalOnProperty(name = "olly.event-log.type", havingValue = "kafka")
@Component
class FinishedInteractions implements Predicate<UUID> {
  private final TallyView view;
  private final Set<UUID> asked = ConcurrentHashMap.newKeySet();
  private volatile Set<UUID> finished = Set.of();

  FinishedInteractions(TallyView view) {
    this.view = view;
  }

  @Override
  public boolean test(UUID interactionId) {
    asked.add(interactionId);
    return finished.contains(interactionId);
  }

  /** A cron task gets its own thread, while one with a fixed delay would hold up the others. */
  @Scheduled(cron = "*/10 * * * * *")
  void lookUp() {
    List<UUID> ids = List.copyOf(asked);
    Set<UUID> found = new HashSet<>();
    for (UUID id : ids) {
      if (view.latest(id).filter(tally -> tally.seq() == TallySnapshot.FINAL_SEQ).isPresent()) {
        found.add(id);
      }
    }
    finished = found;
    ids.forEach(asked::remove);
  }
}
