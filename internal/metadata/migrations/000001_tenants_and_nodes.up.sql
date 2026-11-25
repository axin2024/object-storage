CREATE TABLE tenants (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    name VARBINARY(63) NOT NULL UNIQUE,
    quota_bytes BIGINT UNSIGNED NOT NULL,
    retained_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    reserved_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CHECK (quota_bytes BETWEEN 1 AND 9223372036854775807),
    CHECK (retained_bytes + reserved_bytes <= quota_bytes)
) ENGINE=InnoDB;

CREATE TABLE buckets (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    name VARBINARY(63) NOT NULL,
    replica_count TINYINT UNSIGNED NOT NULL,
    write_quorum TINYINT UNSIGNED NOT NULL,
    upload_ttl_seconds INT UNSIGNED NOT NULL,
    version_retention_seconds INT UNSIGNED,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    UNIQUE KEY tenant_bucket_name (tenant_id, name),
    UNIQUE KEY tenant_bucket_id (tenant_id, id),
    FOREIGN KEY (tenant_id) REFERENCES tenants(id),
    CHECK (replica_count BETWEEN 1 AND 9),
    CHECK (write_quorum BETWEEN 1 AND replica_count),
    CHECK (upload_ttl_seconds BETWEEN 60 AND 604800),
    CHECK (version_retention_seconds IS NULL OR version_retention_seconds >= 3600)
) ENGINE=InnoDB;

CREATE TABLE credentials (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED,
    label VARBINARY(63) NOT NULL,
    permission ENUM('read', 'write', 'admin') NOT NULL,
    digest BINARY(32) NOT NULL UNIQUE,
    expires_at DATETIME(6) NOT NULL,
    revoked_at DATETIME(6),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    UNIQUE KEY tenant_credential_id (tenant_id, id),
    FOREIGN KEY (tenant_id) REFERENCES tenants(id),
    FOREIGN KEY (tenant_id, bucket_id) REFERENCES buckets(tenant_id, id)
) ENGINE=InnoDB;

CREATE TABLE nodes (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    name VARBINARY(63) NOT NULL UNIQUE,
    zone VARBINARY(63) NOT NULL,
    endpoint VARBINARY(512) NOT NULL UNIQUE,
    state ENUM('active', 'draining', 'retired') NOT NULL DEFAULT 'active',
    capacity_bytes BIGINT UNSIGNED NOT NULL,
    used_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    last_seen_at DATETIME(6),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CHECK (capacity_bytes BETWEEN 1 AND 9223372036854775807),
    CHECK (used_bytes <= capacity_bytes)
) ENGINE=InnoDB;

CREATE TABLE audit_events (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    credential_id BIGINT UNSIGNED,
    event_type VARBINARY(48) NOT NULL,
    target_id BIGINT UNSIGNED NOT NULL,
    details JSON NOT NULL,
    occurred_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    KEY audit_tenant (tenant_id, id),
    FOREIGN KEY (tenant_id) REFERENCES tenants(id),
    FOREIGN KEY (tenant_id, credential_id) REFERENCES credentials(tenant_id, id)
) ENGINE=InnoDB;
