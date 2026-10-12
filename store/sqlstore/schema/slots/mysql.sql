CREATE TABLE IF NOT EXISTS relay_slots (
    namespace VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    service VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    tenant VARBINARY(128) NOT NULL,
    leases MEDIUMTEXT NOT NULL,
    PRIMARY KEY (namespace, service, tenant)
) ENGINE=InnoDB;
