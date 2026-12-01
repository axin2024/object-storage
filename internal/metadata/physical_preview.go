package metadata

import (
	"context"
	"database/sql"
	"math"
	"sort"
	"unicode/utf8"
)

type MigrationFilter struct {
	Pool      string `json:"pool"`
	Prefix    string `json:"prefix"`
	History   bool   `json:"include_history"`
	VersionID uint64 `json:"version_id,omitempty"`
}

type MigrationVersion struct {
	ID       uint64 `json:"version_id"`
	Key      string `json:"key"`
	Bytes    int64  `json:"bytes"`
	Excluded string `json:"excluded,omitempty"`
}

type MigrationPreview struct {
	Pool      PhysicalPool       `json:"pool"`
	Versions  []MigrationVersion `json:"versions"`
	Logical   int64              `json:"candidate_bytes"`
	CopyBytes int64              `json:"additional_copy_bytes"`
	FreeBytes int64              `json:"allocatable_bytes"`
	Blocked   string             `json:"blocked,omitempty"`
	Blocks    []PoolPlacement    `json:"blocks"`
}

type PoolPlacement struct {
	BlockID uint64   `json:"block_id"`
	Bytes   int64    `json:"bytes"`
	Nodes   []uint64 `json:"node_ids"`
}

type poolDisk struct {
	id     uint64
	domain string
	free   int64
}

func (s *Store) PreviewMigration(ctx context.Context, p Principal, bucket string, filter MigrationFilter) (MigrationPreview, error) {
	if !slug.MatchString(filter.Pool) || len(filter.Prefix) > 1024 || !utf8.ValidString(filter.Prefix) {
		return MigrationPreview{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return MigrationPreview{}, err
	}
	defer tx.Rollback()
	bucketID, _, err := scopedBucket(ctx, tx, p, bucket)
	if err != nil {
		return MigrationPreview{}, err
	}
	if !p.CanAdmin(bucketID) {
		return MigrationPreview{}, ErrForbidden
	}
	preview := MigrationPreview{Versions: []MigrationVersion{}, Blocks: []PoolPlacement{}}
	pool := &preview.Pool
	err = tx.QueryRowContext(ctx, "SELECT id,name,medium,min_replicas,reserve_bytes FROM storage_pools WHERE name=?", filter.Pool).
		Scan(&pool.ID, &pool.Name, &pool.Medium, &pool.MinReplicas, &pool.ReserveBytes)
	if err != nil {
		return preview, lookupError("find physical pool", err)
	}
	args := []any{p.tenant, bucketID, []byte(filter.Prefix)}
	selection := ` FROM object_versions v JOIN object_heads h ON v.head_id=h.id LEFT JOIN archive_protections a ON a.version_id=v.id
		WHERE v.tenant_id=? AND v.bucket_id=? AND h.object_key>=? AND v.kind='object' AND v.quarantined_at IS NULL`
	if upper := prefixCeiling(filter.Prefix); upper != nil {
		selection += " AND h.object_key<?"
		args = append(args, upper)
	}
	if filter.VersionID != 0 {
		selection += " AND v.id=?"
		args = append(args, filter.VersionID)
	} else if !filter.History {
		selection += " AND h.current_version_id=v.id"
	}
	rows, err := tx.QueryContext(ctx, `SELECT v.id,h.object_key,v.bytes,CASE WHEN v.pruned_at IS NOT NULL THEN 'pruned'
		WHEN a.frozen_at IS NOT NULL THEN 'legal_hold' WHEN a.retain_until>UTC_TIMESTAMP(6) THEN 'retention' ELSE '' END`+
		selection+" ORDER BY h.object_key,v.id LIMIT 1001", args...)
	if err != nil {
		return preview, err
	}
	for rows.Next() {
		var v MigrationVersion
		if err := rows.Scan(&v.ID, &v.Key, &v.Bytes, &v.Excluded); err != nil {
			rows.Close()
			return preview, err
		}
		preview.Versions = append(preview.Versions, v)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return preview, err
	}
	if err := rows.Close(); err != nil {
		return preview, err
	}
	if len(preview.Versions) > 1000 {
		return preview, ErrInvalid
	}
	if filter.VersionID != 0 && len(preview.Versions) == 0 {
		return preview, ErrNotFound
	}
	disks, err := migrationDisks(ctx, tx, *pool)
	if err != nil {
		return preview, err
	}
	for _, d := range disks {
		preview.FreeBytes += min(d.free, math.MaxInt64-preview.FreeBytes)
	}
	seen := map[uint64]bool{}
	for _, v := range preview.Versions {
		if v.Excluded != "" {
			continue
		}
		if math.MaxInt64-preview.Logical < v.Bytes {
			return preview, ErrInvalid
		}
		preview.Logical += v.Bytes
		blocks, err := loadObjectBlocks(ctx, tx, p.tenant, Version{ID: v.ID, Bytes: v.Bytes})
		if err != nil {
			return preview, err
		}
		for _, block := range blocks {
			if seen[block.ID] {
				continue
			}
			seen[block.ID] = true
			healthy, err := healthyPoolNodes(ctx, tx, pool.ID, block.ID)
			if err != nil {
				return preview, err
			}
			plan, additional, ok := placePoolBlock(disks, healthy, pool.MinReplicas, block.Block)
			if math.MaxInt64-preview.CopyBytes < additional {
				return preview, ErrInvalid
			}
			preview.CopyBytes += additional
			preview.Blocks = append(preview.Blocks, plan)
			if !ok {
				preview.Blocked = "insufficient_capacity_or_failure_domains"
			}
		}
	}
	return preview, tx.Commit()
}

func migrationDisks(ctx context.Context, tx *sql.Tx, pool PhysicalPool) ([]poolDisk, error) {
	rows, err := tx.QueryContext(ctx, `SELECT n.id,CONCAT(m.site,'/',n.zone),n.capacity_bytes-n.used_bytes
		FROM storage_pool_nodes m JOIN nodes n ON n.id=m.node_id WHERE m.pool_id=? AND n.state='active' ORDER BY n.id`, pool.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var disks []poolDisk
	for rows.Next() {
		var d poolDisk
		if err := rows.Scan(&d.id, &d.domain, &d.free); err != nil {
			return nil, err
		}
		d.free = max(0, d.free-pool.ReserveBytes)
		disks = append(disks, d)
	}
	return disks, rows.Err()
}

func healthyPoolNodes(ctx context.Context, tx *sql.Tx, pool, block uint64) (map[uint64]bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT r.node_id FROM replicas r JOIN storage_pool_nodes m ON m.node_id=r.node_id
		WHERE m.pool_id=? AND r.block_id=? AND r.state='healthy'`, pool, block)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[uint64]bool{}
	for rows.Next() {
		var id uint64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = true
	}
	return out, rows.Err()
}

func placePoolBlock(disks []poolDisk, healthy map[uint64]bool, copies int, block Block) (PoolPlacement, int64, bool) {
	// Reuse healthy copies first. Prefer capacity in independent domains for new copies.
	sort.SliceStable(disks, func(i, j int) bool {
		if healthy[disks[i].id] != healthy[disks[j].id] {
			return healthy[disks[i].id]
		}
		if disks[i].free != disks[j].free {
			return disks[i].free > disks[j].free
		}
		return disks[i].id < disks[j].id
	})
	plan := PoolPlacement{BlockID: block.ID, Bytes: block.Size, Nodes: []uint64{}}
	domains := map[string]bool{}
	existing := 0
	for i := range disks {
		d := &disks[i]
		if domains[d.domain] || (!healthy[d.id] && d.free < block.Size) {
			continue
		}
		if healthy[d.id] {
			existing++
		} else {
			d.free -= block.Size
		}
		plan.Nodes = append(plan.Nodes, d.id)
		domains[d.domain] = true
		if len(plan.Nodes) == copies {
			break
		}
	}
	return plan, int64(copies-existing) * block.Size, len(plan.Nodes) == copies
}
