ALTER TABLE sessions ADD COLUMN idempotency_key UUID;
ALTER TABLE sessions ADD CONSTRAINT uq_sessions_tenant_id_idempotency_key UNIQUE (tenant_id, idempotency_key);

ALTER TABLE interactions ADD COLUMN idempotency_key UUID;
ALTER TABLE interactions ADD CONSTRAINT uq_interactions_session_id_idempotency_key UNIQUE (session_id, idempotency_key);
