package metadata

import (
	"context"
	"database/sql"
	"errors"
)

type PhysicalPool struct {
	ID           uint64 `json:"id"`
	Name         string `json:"name"`
	Medium       string `json:"medium"`
	MinReplicas  int    `json:"min_replicas"`
	ReserveBytes int64  `json:"reserve_bytes_per_node"`
}

type PoolNode struct {
	Node
	Pool string `json:"pool"`
	Site string `json:"site"`
	Free int64  `json:"allocatable_bytes"`
}

// On an approved node retirement, honor each referencing version's own pool
// and retention policy. A healthy replica in another pool cannot satisfy it.
func physicalDrainAllowed(ctx context.Context, tx *sql.Tx, block, node uint64) (bool, error) {
	var mapped bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM storage_pool_nodes WHERE node_id=?)", node).Scan(&mapped); err != nil || !mapped {
		return !mapped, err
	}
	type requirement struct {
		pool   uint64
		copies int
	}
	var needs []requirement
	rows, err := tx.QueryContext(ctx, `SELECT COALESCE(a.pool_id,0),COALESCE(p.min_replicas,b.replica_count),
		(l.frozen_at IS NOT NULL OR COALESCE(l.retain_until>UTC_TIMESTAMP(6),0))
		FROM manifest_parts m JOIN object_versions v ON v.id=m.version_id JOIN buckets b ON b.id=v.bucket_id
		LEFT JOIN physical_version_pools a ON a.version_id=v.id LEFT JOIN storage_pools p ON p.id=a.pool_id
		LEFT JOIN archive_protections l ON l.version_id=v.id WHERE m.block_id=? FOR SHARE`, block)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var r requirement
		var held bool
		if err = rows.Scan(&r.pool, &r.copies, &held); err != nil {
			return false, err
		}
		if held {
			return false, nil
		}
		needs = append(needs, r)
	}
	if err = rows.Err(); err != nil {
		return false, err
	}
	var uploads int
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(u.replica_count),0) FROM upload_parts m JOIN uploads u ON u.id=m.upload_id
		WHERE m.block_id=? AND u.state='open'`, block).Scan(&uploads); err != nil {
		return false, err
	}
	if uploads > 0 {
		needs = append(needs, requirement{copies: uploads})
	}
	available := map[uint64]map[string]bool{}
	rows, err = tx.QueryContext(ctx, `SELECT COALESCE(m.pool_id,0),COALESCE(p.medium,'hot'),CONCAT(COALESCE(m.site,''),'/',n.zone),n.name
		FROM replicas r JOIN nodes n ON n.id=r.node_id LEFT JOIN storage_pool_nodes m ON m.node_id=n.id LEFT JOIN storage_pools p ON p.id=m.pool_id
		WHERE r.block_id=? AND r.node_id<>? AND r.state='healthy' AND n.state='active' FOR SHARE`, block, node)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	available[0] = map[string]bool{}
	for rows.Next() {
		var pool uint64
		var medium, domain, name string
		if err = rows.Scan(&pool, &medium, &domain, &name); err != nil {
			return false, err
		}
		if pool != 0 {
			if available[pool] == nil {
				available[pool] = map[string]bool{}
			}
			available[pool][domain] = true
		}
		if medium == "hot" {
			available[0][name] = true
		}
	}
	if err = rows.Err(); err != nil {
		return false, err
	}
	for _, r := range needs {
		if len(available[r.pool]) < r.copies {
			return false, nil
		}
	}
	return true, nil
}

// Global placement configuration is restricted to the operator database CLI.
func (s *Store) ConfigurePool(ctx context.Context, name, medium string, copies int, reserve int64) (PhysicalPool, error) {
	if !slug.MatchString(name) || (medium != "hot" && medium != "cold") || copies < 1 || copies > 9 || reserve < 0 {
		return PhysicalPool{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return PhysicalPool{}, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO storage_pools(name,medium,min_replicas,reserve_bytes) VALUES (?,?,?,?)
		ON DUPLICATE KEY UPDATE name=VALUES(name)`, name, medium, copies, reserve)
	if err != nil {
		return PhysicalPool{}, err
	}
	var p PhysicalPool
	err = tx.QueryRowContext(ctx, "SELECT id,name,medium,min_replicas,reserve_bytes FROM storage_pools WHERE name=? FOR UPDATE", name).
		Scan(&p.ID, &p.Name, &p.Medium, &p.MinReplicas, &p.ReserveBytes)
	if err != nil {
		return p, err
	}
	if p.Medium != medium {
		return p, ErrConflict
	}
	if _, err = tx.ExecContext(ctx, "UPDATE storage_pools SET min_replicas=?,reserve_bytes=? WHERE id=?", copies, reserve, p.ID); err != nil {
		return p, err
	}
	p.MinReplicas, p.ReserveBytes = copies, reserve
	return p, tx.Commit()
}

func (s *Store) BindPoolNode(ctx context.Context, pool, name, site string) (PoolNode, error) {
	if !slug.MatchString(pool) || !slug.MatchString(name) || !slug.MatchString(site) {
		return PoolNode{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return PoolNode{}, err
	}
	defer tx.Rollback()
	var p PhysicalPool
	err = tx.QueryRowContext(ctx, "SELECT id,name,medium,min_replicas,reserve_bytes FROM storage_pools WHERE name=? FOR UPDATE", pool).
		Scan(&p.ID, &p.Name, &p.Medium, &p.MinReplicas, &p.ReserveBytes)
	if err != nil {
		return PoolNode{}, lookupError("read physical pool", err)
	}
	n := PoolNode{Pool: pool, Site: site}
	err = tx.QueryRowContext(ctx, "SELECT "+nodeFields+" FROM nodes n WHERE name=? FOR UPDATE", name).Scan(&n.ID, &n.Name, &n.Zone, &n.Endpoint, &n.State, &n.Capacity, &n.Used, &n.LastSeen)
	if err != nil {
		return n, lookupError("read pool member", err)
	}
	var priorID uint64
	var priorSite string
	err = tx.QueryRowContext(ctx, "SELECT pool_id,site FROM storage_pool_nodes WHERE node_id=?", n.ID).Scan(&priorID, &priorSite)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return n, err
	}
	if priorID != p.ID || priorSite != site {
		// Existing V4 data nodes may join a hot pool without reclassifying their bytes.
		if n.State != "active" || (n.Used > 0 && (priorID != 0 || p.Medium != "hot")) {
			return n, ErrConflict
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO storage_pool_nodes(node_id,pool_id,site) VALUES(?,?,?)
			ON DUPLICATE KEY UPDATE pool_id=VALUES(pool_id),site=VALUES(site)`, n.ID, p.ID, site)
		if err != nil {
			return n, err
		}
	}
	n.Free = max(0, n.Capacity-n.Used-p.ReserveBytes)
	return n, tx.Commit()
}

func (s *Store) PoolNodes(ctx context.Context, pool string) ([]PoolNode, error) {
	if !slug.MatchString(pool) {
		return nil, ErrInvalid
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+nodeFields+`,p.name,m.site,p.reserve_bytes FROM storage_pool_nodes m
		JOIN nodes n ON n.id=m.node_id JOIN storage_pools p ON p.id=m.pool_id WHERE p.name=? ORDER BY m.site,n.zone,n.id`, pool)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []PoolNode{}
	for rows.Next() {
		var n PoolNode
		var reserve int64
		if err := rows.Scan(&n.ID, &n.Name, &n.Zone, &n.Endpoint, &n.State, &n.Capacity, &n.Used, &n.LastSeen, &n.Pool, &n.Site, &reserve); err != nil {
			return nil, err
		}
		if n.State == "active" {
			n.Free = max(0, n.Capacity-n.Used-reserve)
		}
		out = append(out, n)
	}
	return out, rows.Err()
}
