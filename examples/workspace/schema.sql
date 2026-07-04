CREATE TABLE IF NOT EXISTS workspace_records (
    tenant VARBINARY(128) NOT NULL,
    id VARBINARY(80) NOT NULL,
    resource_key VARBINARY(80) NOT NULL,
    owner_id VARCHAR(128) NOT NULL,
    name VARCHAR(255) NOT NULL,
    state VARCHAR(32) NOT NULL,
    storage_id VARBINARY(80),
    index_id VARBINARY(80),
    PRIMARY KEY (tenant, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS storage_namespaces (
    tenant VARBINARY(128) NOT NULL,
    id VARBINARY(80) NOT NULL,
    workspace_id VARBINARY(80) NOT NULL,
    resource_key VARBINARY(80) NOT NULL,
    PRIMARY KEY (tenant, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS search_indexes (
    tenant VARBINARY(128) NOT NULL,
    id VARBINARY(80) NOT NULL,
    workspace_id VARBINARY(80) NOT NULL,
    resource_key VARBINARY(80) NOT NULL,
    PRIMARY KEY (tenant, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS workspace_notifications (
    tenant VARBINARY(128) NOT NULL,
    id VARBINARY(80) NOT NULL,
    user_id VARCHAR(128) NOT NULL,
    workspace_id VARBINARY(80) NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (tenant, id)
) ENGINE=InnoDB;
