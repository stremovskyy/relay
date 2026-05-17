CREATE TABLE IF NOT EXISTS relay_state (
    namespace VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    service VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    tenant VARBINARY(128) NOT NULL,
    run_id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    page_count BIGINT UNSIGNED NOT NULL,
    wake_at BIGINT NOT NULL,
    data LONGBLOB NOT NULL,
    PRIMARY KEY (namespace, service, tenant, run_id),
    INDEX relay_due (namespace, service, wake_at, run_id, tenant)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS relay_pages (
    namespace VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    service VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    tenant VARBINARY(128) NOT NULL,
    run_id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    page_id BIGINT UNSIGNED NOT NULL,
    data LONGBLOB NOT NULL,
    PRIMARY KEY (namespace, service, tenant, run_id, page_id)
) ENGINE=InnoDB;
