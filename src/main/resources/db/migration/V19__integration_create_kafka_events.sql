-- CloudEvents that Kafka doesn't have yet.
CREATE TABLE kafka_events (
    id              UUID                     NOT NULL,
    tenant_id       UUID                     NOT NULL,
    subject         VARCHAR(200)             NOT NULL,
    payload         TEXT                     NOT NULL,
    next_attempt_at TIMESTAMP WITH TIME ZONE NOT NULL,
    version         INTEGER                  NOT NULL,
    created_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT pk_kafka_events PRIMARY KEY (id),
    CONSTRAINT fk_kafka_events_tenant_id FOREIGN KEY (tenant_id) REFERENCES tenants (id)
);

CREATE INDEX ix_kafka_events_next_attempt_at ON kafka_events (next_attempt_at);
