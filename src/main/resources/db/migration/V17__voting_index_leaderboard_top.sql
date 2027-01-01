CREATE INDEX ix_leaderboard_entries_session_id_score_participant_id
    ON leaderboard_entries (session_id, score DESC, participant_id);
DROP INDEX ix_leaderboard_entries_tenant_id_session_id_score;
