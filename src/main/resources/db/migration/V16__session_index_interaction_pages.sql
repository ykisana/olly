CREATE INDEX ix_interactions_session_id_id ON interactions (session_id, id);
DROP INDEX ix_interactions_tenant_id_session_id;
