ALTER TABLE storage_replication_rules ADD UNIQUE KEY replication_pair_owner (pair_id,tenant_id,bucket_id);

CREATE TABLE storage_replication_stages (
    pair_id BINARY(32) NOT NULL,
    source_seq BIGINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    write_epoch BIGINT UNSIGNED NOT NULL,
    entry JSON NOT NULL,
    entry_digest BINARY(32) NOT NULL,
    reserved_bytes BIGINT NOT NULL DEFAULT 0,
    validated_at DATETIME(6),
    published_version_id BIGINT UNSIGNED,
    received_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (pair_id,source_seq),
    UNIQUE KEY replication_stage_owner (pair_id,source_seq,tenant_id),
    FOREIGN KEY (pair_id,tenant_id,bucket_id) REFERENCES storage_replication_rules(pair_id,tenant_id,bucket_id),
    FOREIGN KEY (published_version_id,tenant_id,bucket_id) REFERENCES object_versions(id,tenant_id,bucket_id),
    CHECK (reserved_bytes >= 0 AND (published_version_id IS NULL OR (validated_at IS NOT NULL AND reserved_bytes = 0)))
) ENGINE=InnoDB;

CREATE TABLE storage_replication_stage_parts (
    pair_id BINARY(32) NOT NULL,
    source_seq BIGINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    part_number SMALLINT UNSIGNED NOT NULL,
    block_id BIGINT UNSIGNED NOT NULL,
    confirmed_at DATETIME(6),
    PRIMARY KEY (pair_id,source_seq,part_number),
    KEY replication_part_block (block_id),
    FOREIGN KEY (pair_id,source_seq,tenant_id) REFERENCES storage_replication_stages(pair_id,source_seq,tenant_id),
    FOREIGN KEY (block_id,tenant_id) REFERENCES blocks(id,tenant_id)
) ENGINE=InnoDB;
