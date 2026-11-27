CREATE TABLE archive_protections (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    version_id BIGINT UNSIGNED NOT NULL,
    revision BIGINT UNSIGNED NOT NULL DEFAULT 1,
    retain_until DATETIME(6),
    frozen_at DATETIME(6),
    freeze_reason VARCHAR(240),
    UNIQUE KEY archive_version (version_id),
    UNIQUE KEY archive_tenant_lock (tenant_id, id),
    FOREIGN KEY (version_id, tenant_id, bucket_id) REFERENCES object_versions(id, tenant_id, bucket_id),
    CHECK ((frozen_at IS NULL) = (freeze_reason IS NULL))
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE archive_release_requests (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    lock_id BIGINT UNSIGNED NOT NULL,
    tenant_id BIGINT UNSIGNED NOT NULL,
    lock_revision BIGINT UNSIGNED NOT NULL,
    request_key VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    reason VARCHAR(240) NOT NULL,
    requested_by BIGINT UNSIGNED NOT NULL,
    requested_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    approved_by BIGINT UNSIGNED,
    approved_at DATETIME(6),
    approval_key VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin,
    UNIQUE KEY archive_release_key (lock_id, request_key),
    UNIQUE KEY archive_release_approval (lock_id, approval_key),
    FOREIGN KEY (tenant_id, lock_id) REFERENCES archive_protections(tenant_id, id),
    FOREIGN KEY (tenant_id, requested_by) REFERENCES credentials(tenant_id, id),
    FOREIGN KEY (tenant_id, approved_by) REFERENCES credentials(tenant_id, id),
    CHECK (approved_by IS NULL OR approved_by != requested_by),
    CHECK ((approved_at IS NULL) = (approved_by IS NULL) AND (approval_key IS NULL) = (approved_by IS NULL))
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
