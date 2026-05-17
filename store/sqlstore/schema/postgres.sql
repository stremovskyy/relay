CREATE TABLE IF NOT EXISTS relay_state (
    namespace TEXT NOT NULL,
    service TEXT NOT NULL,
    tenant TEXT NOT NULL,
    run_id TEXT NOT NULL,
    revision BIGINT NOT NULL,
    page_count BIGINT NOT NULL,
    wake_at BIGINT NOT NULL,
    data BYTEA NOT NULL,
    PRIMARY KEY (namespace, service, tenant, run_id)
);

CREATE INDEX IF NOT EXISTS relay_due ON relay_state(namespace, service, wake_at, run_id, tenant);

CREATE TABLE IF NOT EXISTS relay_pages (
    namespace TEXT NOT NULL,
    service TEXT NOT NULL,
    tenant TEXT NOT NULL,
    run_id TEXT NOT NULL,
    page_id BIGINT NOT NULL,
    data BYTEA NOT NULL,
    PRIMARY KEY (namespace, service, tenant, run_id, page_id)
);
