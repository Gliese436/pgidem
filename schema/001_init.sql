-- pgidem table. {{table}} and {{index}} are replaced by schema.SQL.
CREATE TABLE IF NOT EXISTS {{table}} (
    subject      text        NOT NULL,
    key          text        NOT NULL,
    request_hash bytea       NOT NULL,
    status       integer,
    response     bytea,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at   timestamptz NOT NULL,
    PRIMARY KEY (subject, key),
    -- A row is either in progress (both NULL) or completed (both set).
    CHECK ((status IS NULL) = (response IS NULL))
);

CREATE INDEX IF NOT EXISTS {{index}} ON {{table}} (expires_at);
