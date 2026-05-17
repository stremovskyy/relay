CREATE TABLE IF NOT EXISTS relay_state (
    namespace TEXT NOT NULL,
    service TEXT NOT NULL,
    tenant TEXT NOT NULL,
    run_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    page_count INTEGER NOT NULL,
    wake_at INTEGER NOT NULL,
    data BLOB NOT NULL,
    PRIMARY KEY (namespace, service, tenant, run_id)
);

CREATE INDEX IF NOT EXISTS relay_due ON relay_state(namespace, service, wake_at, run_id, tenant);

CREATE TABLE IF NOT EXISTS relay_pages (
    namespace TEXT NOT NULL,
    service TEXT NOT NULL,
    tenant TEXT NOT NULL,
    run_id TEXT NOT NULL,
    page_id INTEGER NOT NULL,
    data BLOB NOT NULL,
    PRIMARY KEY (namespace, service, tenant, run_id, page_id)
);
