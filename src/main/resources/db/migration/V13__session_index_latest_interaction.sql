CREATE INDEX ix_interactions_tenant_id_session_id_opened_at_id
    ON interactions (tenant_id, session_id, opened_at DESC, id DESC);
