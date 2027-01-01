package io.github.ykisana.olly.voting.leaderboard;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.ListCrudRepository;

interface StoredLeaderboardEntryRepository
    extends ListCrudRepository<StoredLeaderboardEntry, UUID> {
  Optional<StoredLeaderboardEntry> findByTenantIdAndSessionIdAndParticipantId(
      UUID tenantId, UUID sessionId, UUID participantId);

  List<StoredLeaderboardEntry> findByTenantIdAndSessionIdOrderByScoreDescParticipantIdAsc(
      UUID tenantId, UUID sessionId, Limit limit);

  /** Records the award unless it already is, and returns how many rows that added. */
  @Modifying
  @Query(
      """
      INSERT INTO leaderboard_awards (id, tenant_id, session_id, created_at)
      SELECT :id, :tenantId, :sessionId, CURRENT_TIMESTAMP
      WHERE NOT EXISTS (SELECT 1 FROM leaderboard_awards WHERE id = :id)
      """)
  int recordAward(UUID id, UUID tenantId, UUID sessionId);
}
