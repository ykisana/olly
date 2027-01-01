CREATE TABLE vote_windows (
    interaction_id UUID           NOT NULL,
    tenant_id      UUID           NOT NULL,
    session_id     UUID           NOT NULL,
    kind           VARCHAR(64)    NOT NULL,
    choices        VARCHAR(65536) NOT NULL,
    correct_choice VARCHAR(65536),
    log_start      VARCHAR(65536) NOT NULL,
    state          VARCHAR(16)    NOT NULL,
    opened_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    closed_at      TIMESTAMP WITH TIME ZONE,
    due_at         TIMESTAMP WITH TIME ZONE,
    version        INTEGER        NOT NULL,
    CONSTRAINT pk_vote_windows PRIMARY KEY (interaction_id),
    CONSTRAINT fk_vote_windows_tenant_id FOREIGN KEY (tenant_id) REFERENCES tenants (id),
    CONSTRAINT fk_vote_windows_session_id FOREIGN KEY (session_id) REFERENCES sessions (id),
    CONSTRAINT fk_vote_windows_interaction_id
        FOREIGN KEY (interaction_id) REFERENCES interactions (id),
    CONSTRAINT ck_vote_windows_state CHECK (state IN ('OPEN', 'CLOSED', 'FINAL', 'UNAVAILABLE'))
);

CREATE INDEX ix_vote_windows_state_due_at ON vote_windows (state, due_at);
