package metadata

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

var ErrPoolPlanBlocked = errors.New("pool cannot satisfy capacity or independent replica requirements")

func (s *Store) PendingPhysicalPools(ctx context.Context, p Principal, bucket string, version uint64) (map[string]bool, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT p.name,i.bucket_id FROM physical_migration_items i JOIN physical_migrations j ON j.id=i.job_id
	JOIN storage_pools p ON p.id=j.pool_id JOIN buckets b ON b.id=i.bucket_id
	WHERE i.tenant_id=? AND b.name=? AND i.version_id=? AND i.verified_at IS NULL`, p.tenant, bucket, version)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	found := map[string]bool{}
	for rows.Next() {
		var pool string
		var id uint64
		if err := rows.Scan(&pool, &id); err != nil {
			return nil, err
		}
		if !p.CanAdmin(id) {
			return nil, ErrForbidden
		}
		found[pool] = true
	}
	return found, rows.Err()
}

type PhysicalMigration struct {
	ID      uint64           `json:"id"`
	Epoch   uint64           `json:"write_epoch"`
	Preview MigrationPreview `json:"plan"`
	Done    []uint64         `json:"verified_version_ids"`
}

func (s *Store) StartPhysicalMigration(ctx context.Context, p Principal, bucket, key string, filter MigrationFilter) (PhysicalMigration, error) {
	if !slug.MatchString(key) {
		return PhysicalMigration{}, ErrInvalid
	}
	preview, err := s.PreviewMigration(ctx, p, bucket, filter)
	if err != nil {
		return PhysicalMigration{}, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return PhysicalMigration{}, err
	}
	defer tx.Rollback()
	id, _, err := scopedBucket(ctx, tx, p, bucket)
	if err != nil {
		return PhysicalMigration{}, err
	}
	if err := authorizeWrite(ctx, tx, p, id, Admin); err != nil {
		return PhysicalMigration{}, err
	}
	epoch, err := guardBucketWriter(ctx, tx, id, requestWriteEpoch(ctx), false)
	if err != nil {
		return PhysicalMigration{}, err
	}
	var prior uint64
	var spec []byte
	err = tx.QueryRowContext(ctx, "SELECT id,spec FROM physical_migrations WHERE bucket_id=? AND request_key=?", id, key).Scan(&prior, &spec)
	if err == nil {
		var previous MigrationFilter
		if err = json.Unmarshal(spec, &previous); err != nil {
			return PhysicalMigration{}, err
		}
		if previous != filter {
			return PhysicalMigration{}, ErrConflict
		}
		if err = tx.Commit(); err != nil {
			return PhysicalMigration{}, err
		}
		return s.PhysicalMigration(ctx, p, bucket, prior)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return PhysicalMigration{}, err
	}
	if preview.Blocked != "" {
		return PhysicalMigration{}, ErrPoolPlanBlocked
	}
	spec, err = json.Marshal(filter)
	if err != nil {
		return PhysicalMigration{}, err
	}
	plan, err := json.Marshal(preview)
	if err != nil {
		return PhysicalMigration{}, err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO physical_migrations (tenant_id,bucket_id,pool_id,write_epoch,request_key,spec,plan)
		VALUES (?,?,?,?,?,?,?)`, p.tenant, id, preview.Pool.ID, epoch, key, spec, plan)
	if err != nil {
		return PhysicalMigration{}, err
	}
	job, err := result.LastInsertId()
	if err != nil {
		return PhysicalMigration{}, err
	}
	for _, v := range preview.Versions {
		if v.Excluded != "" {
			continue
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO physical_migration_items (job_id,version_id,tenant_id,bucket_id,prior_revision)
			VALUES (?,?,?,?,COALESCE((SELECT revision FROM physical_version_pools WHERE version_id=?),0))`, job, v.ID, p.tenant, id, v.ID)
		if err != nil {
			return PhysicalMigration{}, err
		}
	}
	if err = writeAudit(ctx, tx, p.tenant, &p.credential, "physical_migration.start", uint64(job), filter); err != nil {
		return PhysicalMigration{}, err
	}
	return PhysicalMigration{ID: uint64(job), Epoch: epoch, Preview: preview, Done: []uint64{}}, tx.Commit()
}

func (s *Store) PhysicalMigration(ctx context.Context, p Principal, bucket string, job uint64) (PhysicalMigration, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return PhysicalMigration{}, err
	}
	defer tx.Rollback()
	id, _, err := scopedBucket(ctx, tx, p, bucket)
	if err != nil {
		return PhysicalMigration{}, err
	}
	if !p.CanAdmin(id) {
		return PhysicalMigration{}, ErrForbidden
	}
	var m PhysicalMigration
	var plan []byte
	err = tx.QueryRowContext(ctx, "SELECT id,write_epoch,plan FROM physical_migrations WHERE id=? AND bucket_id=? AND tenant_id=?", job, id, p.tenant).Scan(&m.ID, &m.Epoch, &plan)
	if err != nil {
		return m, lookupError("read migration job", err)
	}
	if err = json.Unmarshal(plan, &m.Preview); err != nil {
		return m, err
	}
	rows, err := tx.QueryContext(ctx, "SELECT version_id FROM physical_migration_items WHERE job_id=? AND verified_at IS NOT NULL ORDER BY version_id", job)
	if err != nil {
		return m, err
	}
	defer rows.Close()
	m.Done = []uint64{}
	for rows.Next() {
		var v uint64
		if err := rows.Scan(&v); err != nil {
			return m, err
		}
		m.Done = append(m.Done, v)
	}
	if err := rows.Err(); err != nil {
		return m, err
	}
	return m, tx.Commit()
}

// PublishPhysicalVersion runs only after the controller re-read the target nodes.
// The timeline, version, pool configuration and replica rows are fenced again before switching reads.
func (s *Store) PublishPhysicalVersion(ctx context.Context, p Principal, bucket string, job PhysicalMigration, obj Object, placements map[uint64]PoolPlacement) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	id, _, err := scopedBucket(ctx, tx, p, bucket)
	if err != nil {
		return err
	}
	if err := authorizeWrite(ctx, tx, p, id, Admin); err != nil {
		return err
	}
	if _, err := guardBucketWriter(ctx, tx, id, job.Epoch, false); err != nil {
		return err
	}
	var previous, current uint64
	var done, locked bool
	var minCopies int
	err = tx.QueryRowContext(ctx, `SELECT m.prior_revision,COALESCE(a.revision,0),m.verified_at IS NOT NULL,
		(v.pruned_at IS NOT NULL OR v.quarantined_at IS NOT NULL OR l.frozen_at IS NOT NULL OR COALESCE(l.retain_until>UTC_TIMESTAMP(6),0)),p.min_replicas
		FROM physical_migration_items m JOIN physical_migrations j ON m.job_id=j.id JOIN storage_pools p ON p.id=j.pool_id
		JOIN object_versions v ON v.id=m.version_id LEFT JOIN physical_version_pools a ON a.version_id=v.id
		LEFT JOIN archive_protections l ON l.version_id=v.id WHERE m.job_id=? AND m.version_id=? AND m.bucket_id=? AND m.tenant_id=? FOR UPDATE`,
		job.ID, obj.ID, id, p.tenant).Scan(&previous, &current, &done, &locked, &minCopies)
	if err != nil {
		return lookupError("lock migration item", err)
	}
	if done {
		return nil
	}
	if locked || previous != current {
		return ErrCondition
	}
	for _, b := range obj.Blocks {
		routes := placements[b.ID].Nodes
		domains := map[string]bool{}
		for _, n := range routes {
			var domain string
			err = tx.QueryRowContext(ctx, `SELECT CONCAT(m.site,'/',n.zone) FROM replicas r JOIN nodes n ON n.id=r.node_id
				JOIN storage_pool_nodes m ON m.node_id=n.id WHERE r.block_id=? AND n.id=? AND m.pool_id=? AND n.state='active' AND r.state='healthy' FOR SHARE`,
				b.ID, n, job.Preview.Pool.ID).Scan(&domain)
			if errors.Is(err, sql.ErrNoRows) {
				return ErrPoolPlanBlocked
			}
			if err != nil {
				return err
			}
			domains[domain] = true
		}
		if len(domains) < minCopies {
			return ErrPoolPlanBlocked
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO physical_version_pools (version_id,pool_id,revision) VALUES(?,?,1)
		ON DUPLICATE KEY UPDATE pool_id=VALUES(pool_id),revision=revision+1`, obj.ID, job.Preview.Pool.ID)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "UPDATE physical_migration_items SET verified_at=UTC_TIMESTAMP(6) WHERE job_id=? AND version_id=?", job.ID, obj.ID)
	if err != nil {
		return err
	}
	return tx.Commit()
}
