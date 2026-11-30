CREATE TABLE storage_tier_rates (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    bucket_id BIGINT UNSIGNED NOT NULL,
    currency CHAR(3) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    hot_rate DECIMAL(16,6) NOT NULL,
    cold_rate DECIMAL(16,6) NOT NULL,
    restore_rate DECIMAL(16,6) NOT NULL,
    migration_rate DECIMAL(16,6) NOT NULL,
    effective_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    KEY rate_order (bucket_id, effective_at, id),
    FOREIGN KEY (bucket_id) REFERENCES buckets(id)
) ENGINE=InnoDB;

CREATE TABLE storage_tier_policies (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    bucket_id BIGINT UNSIGNED NOT NULL,
    spec JSON NOT NULL,
    preview JSON NOT NULL,
    rate_id BIGINT UNSIGNED NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    next_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    KEY policy_order (bucket_id,id),
    KEY policy_due (next_at,id),
    FOREIGN KEY (bucket_id) REFERENCES buckets(id),
    FOREIGN KEY (rate_id) REFERENCES storage_tier_rates(id)
) ENGINE=InnoDB;

CREATE TABLE storage_version_tags (
    version_id BIGINT UNSIGNED PRIMARY KEY,
    tags JSON NOT NULL,
    FOREIGN KEY (version_id) REFERENCES object_versions(id)
) ENGINE=InnoDB;

CREATE TABLE storage_tier_jobs (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    version_id BIGINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    kind ENUM('migration','restore') NOT NULL,
    status ENUM('pending','verifying','retry','blocked','complete','expired') NOT NULL DEFAULT 'pending',
    attempts INT UNSIGNED NOT NULL DEFAULT 0,
    source_layer ENUM('hot','cold') NOT NULL,
    target_layer ENUM('hot','cold') NOT NULL,
    write_epoch BIGINT UNSIGNED NOT NULL,
    policy_id BIGINT UNSIGNED,
    release_after INT UNSIGNED,
    location VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    reason VARCHAR(240),
    added_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    next_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    available_until DATETIME(6),
    UNIQUE KEY version_job (version_id, kind),
    KEY tier_job_bucket (bucket_id,id),
    KEY tier_job_due (status,next_at,id),
    KEY tier_restore_file (location),
    FOREIGN KEY (version_id,tenant_id,bucket_id) REFERENCES object_versions(id,tenant_id,bucket_id),
    FOREIGN KEY (policy_id) REFERENCES storage_tier_policies(id)
) ENGINE=InnoDB;

CREATE TABLE storage_tier_locations (
    version_id BIGINT UNSIGNED PRIMARY KEY,
    layer ENUM('hot','cold') NOT NULL,
    location VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    changed_at DATETIME(6) NOT NULL,
    KEY tier_cold_file (location),
    FOREIGN KEY (version_id) REFERENCES object_versions(id)
) ENGINE=InnoDB;

CREATE TABLE storage_tier_usage (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    version_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    metric ENUM('hot','cold','restore','migration') NOT NULL,
    bytes BIGINT UNSIGNED NOT NULL,
    start_at DATETIME(6) NOT NULL,
    end_at DATETIME(6),
    KEY cost_range (bucket_id,start_at,end_at),
    KEY version_usage (version_id,metric,end_at),
    FOREIGN KEY (version_id) REFERENCES object_versions(id),
    FOREIGN KEY (bucket_id) REFERENCES buckets(id)
) ENGINE=InnoDB;
