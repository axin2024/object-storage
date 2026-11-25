CREATE TABLE uploads (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    upload_key BINARY(16) NOT NULL UNIQUE,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    object_key VARBINARY(1024) NOT NULL,
    state ENUM('open', 'published', 'aborted', 'expired') NOT NULL DEFAULT 'open',
    planned_bytes BIGINT UNSIGNED,
    reserved_bytes BIGINT UNSIGNED NOT NULL,
    active_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    staged_delta BIGINT UNSIGNED NOT NULL DEFAULT 0,
    replica_count TINYINT UNSIGNED NOT NULL,
    write_quorum TINYINT UNSIGNED NOT NULL,
    expires_at DATETIME(6) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    finished_at DATETIME(6),
    UNIQUE KEY upload_owner (id, tenant_id),
    KEY bucket_uploads (tenant_id, bucket_id, id),
    KEY upload_expiry (state, expires_at, id),
    FOREIGN KEY (tenant_id, bucket_id) REFERENCES buckets(tenant_id, id),
    CHECK (active_bytes + staged_delta <= reserved_bytes),
    CHECK (planned_bytes IS NULL OR planned_bytes <= 9223372036854775807),
    CHECK (write_quorum BETWEEN 1 AND replica_count)
) ENGINE=InnoDB;

CREATE TABLE block_keys (
    tenant_id BIGINT UNSIGNED NOT NULL,
    digest BINARY(32) NOT NULL,
    current_generation BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (tenant_id, digest),
    FOREIGN KEY (tenant_id) REFERENCES tenants(id)
) ENGINE=InnoDB;

CREATE TABLE blocks (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    digest BINARY(32) NOT NULL,
    generation BIGINT UNSIGNED NOT NULL,
    bytes BIGINT UNSIGNED NOT NULL,
    state ENUM('active', 'deleting', 'deleted') NOT NULL DEFAULT 'active',
    last_reference_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    UNIQUE KEY block_generation (tenant_id, digest, generation),
    UNIQUE KEY block_owner (id, tenant_id),
    KEY block_candidates (state, last_reference_at, id),
    FOREIGN KEY (tenant_id, digest) REFERENCES block_keys(tenant_id, digest),
    CHECK (bytes <= 134217728)
) ENGINE=InnoDB;

CREATE TABLE replicas (
    block_id BIGINT UNSIGNED NOT NULL,
    node_id BIGINT UNSIGNED NOT NULL,
    state ENUM('writing', 'healthy', 'corrupt', 'unreachable', 'deleting', 'deleted') NOT NULL,
    generation BIGINT UNSIGNED NOT NULL,
    lease_until DATETIME(6),
    checked_at DATETIME(6),
    PRIMARY KEY (block_id, node_id),
    KEY node_replicas (node_id, state, block_id),
    FOREIGN KEY (block_id) REFERENCES blocks(id),
    FOREIGN KEY (node_id) REFERENCES nodes(id)
) ENGINE=InnoDB;

CREATE TABLE upload_parts (
    upload_id BIGINT UNSIGNED NOT NULL,
    part_number SMALLINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    block_id BIGINT UNSIGNED NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    recorded_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (upload_id, part_number),
    KEY part_block (block_id, upload_id),
    FOREIGN KEY (upload_id, tenant_id) REFERENCES uploads(id, tenant_id),
    FOREIGN KEY (block_id, tenant_id) REFERENCES blocks(id, tenant_id),
    CHECK (part_number BETWEEN 1 AND 10000)
) ENGINE=InnoDB;

CREATE TABLE part_stages (
    upload_id BIGINT UNSIGNED NOT NULL,
    part_number SMALLINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    block_id BIGINT UNSIGNED NOT NULL,
    stage_key BINARY(16) NOT NULL UNIQUE,
    expected_revision BIGINT UNSIGNED NOT NULL,
    reservation_delta BIGINT UNSIGNED NOT NULL,
    started_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (upload_id, part_number),
    KEY stage_block (block_id, upload_id),
    FOREIGN KEY (upload_id, tenant_id) REFERENCES uploads(id, tenant_id),
    FOREIGN KEY (block_id, tenant_id) REFERENCES blocks(id, tenant_id),
    CHECK (part_number BETWEEN 1 AND 10000)
) ENGINE=InnoDB;
