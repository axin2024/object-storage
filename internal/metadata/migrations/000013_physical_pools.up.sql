CREATE TABLE storage_pools (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    name VARBINARY(63) NOT NULL UNIQUE,
    medium ENUM('hot','cold') NOT NULL,
    min_replicas TINYINT UNSIGNED NOT NULL,
    reserve_bytes BIGINT UNSIGNED NOT NULL,
    CHECK (min_replicas BETWEEN 1 AND 9),
    CHECK (reserve_bytes <= 9223372036854775807)
) ENGINE=InnoDB;

CREATE TABLE storage_pool_nodes (
    node_id BIGINT UNSIGNED PRIMARY KEY,
    pool_id BIGINT UNSIGNED NOT NULL,
    site VARBINARY(63) NOT NULL,
    KEY pool_members (pool_id,site,node_id),
    FOREIGN KEY (node_id) REFERENCES nodes(id),
    FOREIGN KEY (pool_id) REFERENCES storage_pools(id)
) ENGINE=InnoDB;
