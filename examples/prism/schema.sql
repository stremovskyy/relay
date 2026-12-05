CREATE TABLE caller.render (
    slot TINYINT PRIMARY KEY,
    frame BIGINT NOT NULL,
    settings JSON NOT NULL,
    stopped BOOLEAN NOT NULL DEFAULT FALSE,
    paused BOOLEAN NOT NULL DEFAULT FALSE,
    issued INT NOT NULL DEFAULT 0,
    finished INT NOT NULL DEFAULT 0,
    started BIGINT NOT NULL,
    updated BIGINT NOT NULL DEFAULT 0
) ENGINE=InnoDB;

CREATE TABLE caller.tiles (
    frame BIGINT NOT NULL,
    tile INT NOT NULL,
    run_id CHAR(64) NOT NULL,
    ordinal INT,
    data MEDIUMBLOB,
    PRIMARY KEY (frame, tile),
    UNIQUE (frame, ordinal)
) ENGINE=InnoDB;
