CREATE TABLE storage_failover_events (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    pair_id BINARY(32) NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    actor_id BIGINT UNSIGNED NOT NULL,
    action ENUM('fence','promote','rejoin') NOT NULL,
    request_key VARBINARY(63) NOT NULL,
    request_digest BINARY(32) NOT NULL,
    response JSON NOT NULL,
    occurred_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    UNIQUE KEY failover_request (bucket_id,action,request_key),
    KEY failover_history (tenant_id,bucket_id,id),
    FOREIGN KEY (pair_id,tenant_id,bucket_id) REFERENCES storage_replication_rules(pair_id,tenant_id,bucket_id)
) ENGINE=InnoDB;

CREATE TABLE storage_replication_gaps (
    pair_id BINARY(32) NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    retired_epoch BIGINT UNSIGNED NOT NULL,
    first_seq BIGINT UNSIGNED NOT NULL,
    last_seq BIGINT UNSIGNED NOT NULL,
    recorded_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (pair_id,retired_epoch),
    CHECK (first_seq>0 AND last_seq>=first_seq),
    FOREIGN KEY (pair_id,tenant_id,bucket_id) REFERENCES storage_replication_rules(pair_id,tenant_id,bucket_id)
) ENGINE=InnoDB;
