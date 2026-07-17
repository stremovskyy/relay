CREATE TABLE IF NOT EXISTS relay_messages (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    namespace VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    service VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    digest BINARY(32) NOT NULL,
    body LONGBLOB NOT NULL,
    available_at TIMESTAMP(3) NULL DEFAULT CURRENT_TIMESTAMP(3),
    attempt BIGINT NOT NULL DEFAULT 0,
    UNIQUE KEY relay_pending (namespace, service, digest),
    INDEX relay_receive (namespace, service, available_at, id)
) ENGINE=InnoDB;
