CREATE TABLE IF NOT EXISTS relay_slots (
    namespace TEXT NOT NULL,
    service TEXT NOT NULL,
    tenant TEXT NOT NULL,
    leases TEXT NOT NULL,
    PRIMARY KEY (namespace, service, tenant)
);
