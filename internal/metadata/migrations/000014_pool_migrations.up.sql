CREATE TABLE physical_migrations (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    pool_id BIGINT UNSIGNED NOT NULL,
    write_epoch BIGINT UNSIGNED NOT NULL,
    request_key VARBINARY(63) NOT NULL,
    spec JSON NOT NULL,
    plan JSON NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    UNIQUE KEY (bucket_id,request_key),
    UNIQUE KEY migration_owner(id,tenant_id,bucket_id),
    FOREIGN KEY (tenant_id,bucket_id) REFERENCES buckets(tenant_id,id),
    FOREIGN KEY (pool_id) REFERENCES storage_pools(id)
) ENGINE=InnoDB;

CREATE TABLE physical_migration_items (
    job_id BIGINT UNSIGNED NOT NULL,
    version_id BIGINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    prior_revision BIGINT UNSIGNED NOT NULL,
    verified_at DATETIME(6),
    PRIMARY KEY (job_id,version_id),
    FOREIGN KEY (job_id,tenant_id,bucket_id) REFERENCES physical_migrations(id,tenant_id,bucket_id),
    FOREIGN KEY (version_id,tenant_id,bucket_id) REFERENCES object_versions(id,tenant_id,bucket_id)
) ENGINE=InnoDB;

CREATE TABLE physical_version_pools (
    version_id BIGINT UNSIGNED PRIMARY KEY,
    pool_id BIGINT UNSIGNED NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    FOREIGN KEY (version_id) REFERENCES object_versions(id),
    FOREIGN KEY (pool_id) REFERENCES storage_pools(id)
) ENGINE=InnoDB;
