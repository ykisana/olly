CREATE INDEX ix_webhooks_tenant_id_id ON webhooks (tenant_id, id);
DROP INDEX ix_webhooks_tenant_id;

CREATE INDEX ix_webhook_deliveries_webhook_id_id ON webhook_deliveries (webhook_id, id);
DROP INDEX ix_webhook_deliveries_webhook_id;
