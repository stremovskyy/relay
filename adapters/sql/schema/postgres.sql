CREATE TABLE IF NOT EXISTS relay_messages (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    namespace TEXT NOT NULL,
    service TEXT NOT NULL,
    digest BYTEA NOT NULL,
    body BYTEA NOT NULL,
    available_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    attempt BIGINT NOT NULL DEFAULT 0,
    UNIQUE (namespace, service, digest)
);

CREATE INDEX IF NOT EXISTS relay_receive ON relay_messages(namespace, service, available_at, id);
