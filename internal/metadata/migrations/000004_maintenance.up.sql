ALTER TABLE blocks
    ADD COLUMN next_check_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    ADD COLUMN check_attempt BIGINT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN check_lease_until DATETIME(6),
    ADD COLUMN last_check_state ENUM('healthy', 'degraded', 'unrecoverable'),
    ADD COLUMN collect_after DATETIME(6),
    ADD KEY due_checks (state, next_check_at, id),
    ADD KEY due_collection (state, collect_after, id);

CREATE TABLE block_checks (
    block_id BIGINT UNSIGNED NOT NULL,
    attempt BIGINT UNSIGNED NOT NULL,
    state ENUM('healthy', 'degraded', 'unrecoverable') NOT NULL,
    target_copies TINYINT UNSIGNED NOT NULL,
    healthy_copies INT UNSIGNED NOT NULL,
    checked_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (block_id, attempt),
    FOREIGN KEY (block_id) REFERENCES blocks(id)
) ENGINE=InnoDB;

ALTER TABLE nodes
    ADD COLUMN drain_started_at DATETIME(6),
    ADD COLUMN retired_at DATETIME(6),
    ADD COLUMN next_drain_at DATETIME(6),
    ADD COLUMN drain_attempt BIGINT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN drain_cursor BIGINT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN drain_lease_until DATETIME(6),
    ADD KEY due_drains (state, next_drain_at, id);
