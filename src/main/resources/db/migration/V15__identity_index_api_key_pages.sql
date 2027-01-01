CREATE INDEX ix_api_keys_tenant_id_id ON api_keys (tenant_id, id);
DROP INDEX ix_api_keys_tenant_id;
