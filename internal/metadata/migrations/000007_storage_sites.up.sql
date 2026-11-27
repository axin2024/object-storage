CREATE TABLE storage_site (
    singleton TINYINT UNSIGNED PRIMARY KEY,
    site_id VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    region VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    signing_seed BINARY(32) NOT NULL,
    CHECK (singleton = 1)
) ENGINE=InnoDB;

CREATE TABLE storage_replication_rules (
    pair_id BINARY(32) PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    peer_site VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    peer_region VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    peer_tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    peer_bucket VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    peer_public_key BINARY(32) NOT NULL,
    role ENUM('primary','standby','isolated') NOT NULL,
    paired_at DATETIME(6),
    rule_rev BIGINT UNSIGNED NOT NULL DEFAULT 1,
    write_epoch BIGINT UNSIGNED NOT NULL DEFAULT 1,
    snapshot_seq BIGINT UNSIGNED NOT NULL DEFAULT 0,
    checkpoint_seq BIGINT UNSIGNED NOT NULL DEFAULT 0,
    acknowledged_seq BIGINT UNSIGNED NOT NULL DEFAULT 0,
    last_copied_at DATETIME(6),
    last_error VARCHAR(1024),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    UNIQUE KEY replication_bucket (bucket_id),
    FOREIGN KEY (tenant_id, bucket_id) REFERENCES buckets(tenant_id,id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

ALTER TABLE uploads ADD COLUMN write_epoch BIGINT UNSIGNED NOT NULL DEFAULT 0;
ALTER TABLE object_delete_batches ADD COLUMN write_epoch BIGINT UNSIGNED NOT NULL DEFAULT 0;
