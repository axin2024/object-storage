CREATE TABLE bucket_timelines (
    bucket_id BIGINT UNSIGNED PRIMARY KEY,
    sequence BIGINT UNSIGNED NOT NULL DEFAULT 0,
    FOREIGN KEY (bucket_id) REFERENCES buckets(id)
) ENGINE=InnoDB;

INSERT INTO bucket_timelines (bucket_id) SELECT id FROM buckets;

CREATE TABLE object_heads (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    object_key VARBINARY(1024) NOT NULL,
    revision BIGINT UNSIGNED NOT NULL DEFAULT 0,
    current_version_id BIGINT UNSIGNED,
    UNIQUE KEY object_key_owner (tenant_id, bucket_id, object_key),
    UNIQUE KEY object_head_owner (id, tenant_id, bucket_id),
    FOREIGN KEY (tenant_id, bucket_id) REFERENCES buckets(tenant_id, id)
) ENGINE=InnoDB;

CREATE TABLE object_versions (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    head_id BIGINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    bucket_sequence BIGINT UNSIGNED NOT NULL,
    kind ENUM('object', 'delete_marker') NOT NULL,
    bytes BIGINT UNSIGNED NOT NULL,
    digest BINARY(32),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    prune_after DATETIME(6),
    pruned_at DATETIME(6),
    UNIQUE KEY head_revision (head_id, revision),
    UNIQUE KEY head_sequence (head_id, bucket_sequence),
    UNIQUE KEY bucket_sequence (bucket_id, bucket_sequence),
    UNIQUE KEY version_tenant (id, tenant_id),
    UNIQUE KEY version_bucket (id, tenant_id, bucket_id),
    UNIQUE KEY version_head (id, head_id, tenant_id, bucket_id),
    KEY version_expiry (pruned_at, prune_after, id),
    KEY bucket_versions (tenant_id, bucket_id, id),
    FOREIGN KEY (head_id, tenant_id, bucket_id) REFERENCES object_heads(id, tenant_id, bucket_id),
    CHECK ((kind = 'object' AND digest IS NOT NULL) OR (kind = 'delete_marker' AND bytes = 0 AND digest IS NULL))
) ENGINE=InnoDB;

ALTER TABLE object_heads ADD FOREIGN KEY (current_version_id, id, tenant_id, bucket_id)
    REFERENCES object_versions(id, head_id, tenant_id, bucket_id);

CREATE TABLE manifest_parts (
    version_id BIGINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    part_number SMALLINT UNSIGNED NOT NULL,
    block_id BIGINT UNSIGNED NOT NULL,
    byte_offset BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (version_id, part_number),
    KEY version_offsets (version_id, byte_offset, part_number),
    KEY version_block (block_id, version_id),
    FOREIGN KEY (version_id, tenant_id) REFERENCES object_versions(id, tenant_id),
    FOREIGN KEY (block_id, tenant_id) REFERENCES blocks(id, tenant_id)
) ENGINE=InnoDB;

ALTER TABLE uploads ADD COLUMN completed_version_id BIGINT UNSIGNED,
    ADD COLUMN completion_digest BINARY(32),
    ADD FOREIGN KEY (completed_version_id, tenant_id, bucket_id) REFERENCES object_versions(id, tenant_id, bucket_id),
    ADD CHECK ((state = 'published' AND completed_version_id IS NOT NULL AND completion_digest IS NOT NULL)
        OR (state != 'published' AND completed_version_id IS NULL AND completion_digest IS NULL));
