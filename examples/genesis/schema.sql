CREATE TABLE caller.world (
    slot TINYINT PRIMARY KEY,
    session CHAR(32) NOT NULL,
    step INT UNSIGNED NOT NULL,
    target INT UNSIGNED NOT NULL,
    started BIGINT NOT NULL DEFAULT 0,
    completed INT UNSIGNED NOT NULL DEFAULT 0,
    block_size INT UNSIGNED NOT NULL,
    tree BLOB,
    frame LONGBLOB NOT NULL,
    preview LONGBLOB NOT NULL
) ENGINE=InnoDB;

-- Only the unfinished step has staged pages. The last page commits the frame.
CREATE TABLE caller.accelerations (
    first_star INT UNSIGNED PRIMARY KEY,
    workers BLOB NOT NULL,
    terms BIGINT NOT NULL,
    vectors LONGBLOB NOT NULL
) ENGINE=InnoDB;
