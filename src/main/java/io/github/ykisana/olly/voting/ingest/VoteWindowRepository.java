package io.github.ykisana.olly.voting.ingest;

import io.github.ykisana.olly.voting.ingest.VoteWindow.State;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;

interface VoteWindowRepository extends CrudRepository<VoteWindow, UUID> {
  boolean existsByTenantIdAndInteractionIdAndState(UUID tenantId, UUID interactionId, State state);

  Optional<VoteWindow> findByTenantIdAndInteractionIdAndState(
      UUID tenantId, UUID interactionId, State state);

  /** Locks the row until the transaction ends, passing over rows other instances have locked. */
  @Query(
      """
      SELECT * FROM vote_windows
      WHERE state = 'CLOSED' AND due_at <= :now
      ORDER BY due_at
      LIMIT 1
      FOR UPDATE SKIP LOCKED
      """)
  Optional<VoteWindow> lockNextDue(Instant now);

  @Modifying
  @Query(
      """
      UPDATE vote_windows SET due_at = :dueAt
      WHERE interaction_id = :interactionId AND state = 'CLOSED'
      """)
  void postpone(UUID interactionId, Instant dueAt);
}
