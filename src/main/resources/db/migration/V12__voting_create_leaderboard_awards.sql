-- One row per award that must be added only once, however often it's tried.
CREATE TABLE leaderboard_awards (
    id          UUID NOT NULL,
    tenant_id   UUID NOT NULL,
    session_id  UUID NOT NULL,
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT pk_leaderboard_awards PRIMARY KEY (id),
    CONSTRAINT fk_leaderboard_awards_tenant_id FOREIGN KEY (tenant_id) REFERENCES tenants (id),
    CONSTRAINT fk_leaderboard_awards_session_id FOREIGN KEY (session_id) REFERENCES sessions (id)
);
