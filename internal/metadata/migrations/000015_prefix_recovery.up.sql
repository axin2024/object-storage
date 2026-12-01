CREATE TABLE prefix_recoveries (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    requested_by BIGINT UNSIGNED NOT NULL,
    approved_by BIGINT UNSIGNED,
    request_key VARBINARY(63) NOT NULL,
    write_epoch BIGINT UNSIGNED NOT NULL,
    spec JSON NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    UNIQUE KEY (bucket_id,request_key),
    UNIQUE KEY recovery_owner (id,tenant_id,bucket_id),
    FOREIGN KEY (tenant_id,bucket_id) REFERENCES buckets(tenant_id,id),
    FOREIGN KEY (tenant_id,requested_by) REFERENCES credentials(tenant_id,id),
    FOREIGN KEY (tenant_id,approved_by) REFERENCES credentials(tenant_id,id)
) ENGINE=InnoDB;

CREATE TABLE prefix_recovery_items (
    job_id BIGINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    source_id BIGINT UNSIGNED NOT NULL,
    target_key VARBINARY(1024) NOT NULL,
    collision_at_preview BOOLEAN NOT NULL,
    status ENUM('pending','restored','skipped') NOT NULL DEFAULT 'pending',
    target_id BIGINT UNSIGNED,
    verified_digest BINARY(32),
    PRIMARY KEY (job_id,source_id),
    FOREIGN KEY (job_id,tenant_id,bucket_id) REFERENCES prefix_recoveries(id,tenant_id,bucket_id),
    FOREIGN KEY (source_id,tenant_id,bucket_id) REFERENCES object_versions(id,tenant_id,bucket_id),
    FOREIGN KEY (target_id,tenant_id,bucket_id) REFERENCES object_versions(id,tenant_id,bucket_id)
) ENGINE=InnoDB;
