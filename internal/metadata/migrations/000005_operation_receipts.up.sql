CREATE TABLE object_delete_batches (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant_id BIGINT UNSIGNED NOT NULL,
    bucket_id BIGINT UNSIGNED NOT NULL,
    credential_id BIGINT UNSIGNED NOT NULL,
    request_key VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_digest BINARY(32) NOT NULL,
    items JSON NOT NULL,
    next_item SMALLINT UNSIGNED NOT NULL DEFAULT 0,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    UNIQUE KEY delete_batch_owner (tenant_id, bucket_id, credential_id, request_key),
    KEY delete_batch_page (tenant_id, bucket_id, credential_id, id),
    FOREIGN KEY (tenant_id, bucket_id) REFERENCES buckets (tenant_id, id),
    FOREIGN KEY (tenant_id, credential_id) REFERENCES credentials (tenant_id, id),
    CHECK (JSON_TYPE(items) = 'ARRAY' AND JSON_LENGTH(items) BETWEEN 1 AND 50 AND next_item <= JSON_LENGTH(items))
) ENGINE=InnoDB;

CREATE TABLE node_drain_requests (
    node_id BIGINT UNSIGNED PRIMARY KEY,
    reason VARCHAR(240) NOT NULL,
    requested_by VARCHAR(320) NOT NULL,
    requested_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    approved_by VARCHAR(320),
    approved_at DATETIME(6),
    FOREIGN KEY (node_id) REFERENCES nodes (id),
    CHECK ((approved_by IS NULL) = (approved_at IS NULL))
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
