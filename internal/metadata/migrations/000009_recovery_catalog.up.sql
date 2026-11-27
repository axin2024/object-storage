ALTER TABLE object_versions ADD COLUMN quarantined_at DATETIME(6);

CREATE TABLE storage_recovery_points (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    actor_id BIGINT UNSIGNED NOT NULL,
    write_epoch BIGINT UNSIGNED NOT NULL,
    checkpoint_seq BIGINT UNSIGNED NOT NULL,
    object_prefix VARBINARY(1024) NOT NULL,
    cursor_seq BIGINT UNSIGNED NOT NULL DEFAULT 0,
    manifest_hash BINARY(32) NOT NULL,
    versions BIGINT UNSIGNED NOT NULL DEFAULT 0,
    verified_objects BIGINT UNSIGNED NOT NULL DEFAULT 0,
    delete_markers BIGINT UNSIGNED NOT NULL DEFAULT 0,
    pruned_objects BIGINT UNSIGNED NOT NULL DEFAULT 0,
    damaged_objects BIGINT UNSIGNED NOT NULL DEFAULT 0,
    state ENUM('pending','verified','incomplete') NOT NULL DEFAULT 'pending',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    expires_at DATETIME(6) NOT NULL,
    verified_at DATETIME(6),
    UNIQUE KEY recovery_point_scope (id,tenant_id,bucket_id),
    KEY recovery_point_bucket (tenant_id,bucket_id,id),
    FOREIGN KEY (tenant_id,bucket_id) REFERENCES buckets(tenant_id,id)
) ENGINE=InnoDB;

CREATE TABLE storage_recovery_entries (
    point_id BIGINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    source_seq BIGINT UNSIGNED NOT NULL,
    version_id BIGINT UNSIGNED NOT NULL,
    was_pruned BOOLEAN NOT NULL,
    result ENUM('pending','verified','delete_marker','pruned','damaged') NOT NULL DEFAULT 'pending',
    PRIMARY KEY (point_id,source_seq),
    KEY recovery_entry_version (version_id),
    FOREIGN KEY (point_id,tenant_id,bucket_id) REFERENCES storage_recovery_points(id,tenant_id,bucket_id),
    FOREIGN KEY (version_id,tenant_id,bucket_id) REFERENCES object_versions(id,tenant_id,bucket_id)
) ENGINE=InnoDB;
