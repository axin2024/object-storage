package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const MinimumCollectionGrace = time.Hour

const prunableVersion = `v.pruned_at IS NULL AND v.prune_after <= UTC_TIMESTAMP(6) AND v.quarantined_at IS NULL
	AND NOT EXISTS(SELECT 1 FROM object_heads h WHERE h.id = v.head_id AND h.current_version_id = v.id)
	AND NOT EXISTS(SELECT 1 FROM archive_protections a WHERE a.version_id = v.id
		AND (a.frozen_at IS NOT NULL OR a.retain_until > UTC_TIMESTAMP(6)))
	AND NOT EXISTS(SELECT 1 FROM storage_replication_rules r WHERE r.bucket_id=v.bucket_id
		AND (r.role<>'primary' OR v.bucket_sequence > r.acknowledged_seq))
	AND NOT EXISTS(SELECT 1 FROM storage_recovery_entries e JOIN storage_recovery_points p ON p.id=e.point_id
		WHERE e.version_id=v.id AND p.expires_at > UTC_TIMESTAMP(6))`

func (s *Store) PruneVersion(ctx context.Context) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var version, tenant uint64
	err = tx.QueryRowContext(ctx, `SELECT v.id,v.tenant_id FROM object_versions v WHERE `+prunableVersion+
		` ORDER BY v.prune_after,v.id LIMIT 1`).Scan(&version, &tenant)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim retained version: %w", err)
	}
	if err := lockTenant(ctx, tx, tenant); err != nil {
		return false, err
	}
	var size int64
	err = tx.QueryRowContext(ctx, `SELECT v.bytes FROM object_versions v WHERE v.id=? AND `+prunableVersion+` FOR UPDATE OF v`, version).Scan(&size)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("confirm version still eligible for pruning: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE blocks b JOIN manifest_parts p ON p.block_id = b.id
		SET b.last_reference_at = UTC_TIMESTAMP(6) WHERE p.version_id = ?`, version); err != nil {
		return false, fmt.Errorf("record expired version references: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM manifest_parts WHERE version_id = ?`, version); err != nil {
		return false, fmt.Errorf("detach expired version manifest: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE object_versions SET pruned_at = UTC_TIMESTAMP(6) WHERE id = ?`, version); err != nil {
		return false, fmt.Errorf("settle version expiry: %w", err)
	}
	if size > 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE tenants SET retained_bytes = retained_bytes - ? WHERE id = ?`, size, tenant); err != nil {
			return false, fmt.Errorf("release expired version quota: %w", err)
		}
	}
	if err := writeAudit(ctx, tx, tenant, nil, "version_pruned", version, map[string]int64{"bytes": size}); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (s *Store) ClaimCollection(ctx context.Context, grace time.Duration) (Block, bool, error) {
	if grace < MinimumCollectionGrace {
		return Block{}, false, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Block{}, false, err
	}
	defer tx.Rollback()
	block, err := scanBlock(tx.QueryRowContext(ctx, `SELECT `+blockFields+` FROM blocks b
		WHERE b.state = 'deleting' AND b.collect_after <= UTC_TIMESTAMP(6)
		ORDER BY b.collect_after, b.id LIMIT 1 FOR UPDATE SKIP LOCKED`))
	fresh := errors.Is(err, sql.ErrNoRows)
	if fresh {
		block, err = scanBlock(tx.QueryRowContext(ctx, `SELECT `+blockFields+` FROM blocks b
			WHERE b.state = 'active' AND b.last_reference_at <= TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6))
			AND (b.check_lease_until IS NULL OR b.check_lease_until <= UTC_TIMESTAMP(6))
			AND NOT `+anyReference+` ORDER BY b.last_reference_at, b.id LIMIT 1 FOR UPDATE SKIP LOCKED`, -int64(grace.Seconds())))
	}
	if errors.Is(err, sql.ErrNoRows) {
		return Block{}, false, nil
	}
	if err != nil {
		return Block{}, false, fmt.Errorf("claim unreferenced block: %w", err)
	}
	if fresh {
		var referenced bool
		if err := tx.QueryRowContext(ctx, `SELECT `+anyReference+` FROM blocks b WHERE b.id = ?`, block.ID).Scan(&referenced); err != nil {
			return Block{}, false, err
		}
		if referenced {
			return Block{}, false, nil
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE blocks SET state = 'deleting', collect_after = UTC_TIMESTAMP(6) + INTERVAL 5 MINUTE WHERE id = ?`, block.ID); err != nil {
		return Block{}, false, fmt.Errorf("fence blocks against new references: %w", err)
	}
	return block, true, tx.Commit()
}

func (s *Store) FinishCollection(ctx context.Context, blockID uint64) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var tenant uint64
	if err := tx.QueryRowContext(ctx, `SELECT tenant_id FROM blocks WHERE id = ?`, blockID).Scan(&tenant); err != nil {
		return lookupError("find collected block tenant", err)
	}
	if err := lockTenant(ctx, tx, tenant); err != nil {
		return err
	}
	var pending bool
	err = tx.QueryRowContext(ctx, `SELECT b.tenant_id, EXISTS(SELECT 1 FROM replicas r WHERE r.block_id = b.id AND r.state != 'deleted')
		FROM blocks b WHERE b.id = ? AND b.state = 'deleting' AND NOT `+anyReference+` FOR UPDATE`, blockID).Scan(&tenant, &pending)
	if err != nil {
		return lookupError("verify block no longer has references", err)
	}
	if pending {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE blocks SET state = 'deleted', collect_after = NULL WHERE id = ?`, blockID); err != nil {
		return fmt.Errorf("settle collected generation: %w", err)
	}
	if err := writeAudit(ctx, tx, tenant, nil, "block_collected", blockID, map[string]uint64{"block_id": blockID}); err != nil {
		return err
	}
	return tx.Commit()
}

type RemovalLease struct {
	BlockID uint64
	Node    Node
	Attempt uint64
	bytes   int64
}

func (s *Store) ReplicaNodes(ctx context.Context, block uint64) ([]uint64, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT node_id FROM replicas WHERE block_id = ? AND state != 'deleted' ORDER BY node_id`, block)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []uint64
	for rows.Next() {
		var id uint64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Store) ClaimRemoval(ctx context.Context, blockID, nodeID uint64, drain bool) (RemovalLease, bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return RemovalLease{}, false, err
	}
	defer tx.Rollback()
	lease := RemovalLease{BlockID: blockID}
	var blockState, replicaState string
	var busy bool
	err = tx.QueryRowContext(ctx, `SELECT state, bytes FROM blocks WHERE id = ? FOR UPDATE`, blockID).Scan(&blockState, &lease.bytes)
	if err != nil {
		return RemovalLease{}, false, lookupError("lock block for removal", err)
	}
	n := &lease.Node
	err = tx.QueryRowContext(ctx, `SELECT `+nodeFields+`, r.state, r.generation, COALESCE(r.lease_until > UTC_TIMESTAMP(6), FALSE)
		FROM replicas r JOIN nodes n ON n.id = r.node_id WHERE r.block_id = ? AND r.node_id = ? FOR UPDATE OF r`, blockID, nodeID).
		Scan(&n.ID, &n.Name, &n.Zone, &n.Endpoint, &n.State, &n.Capacity, &n.Used, &n.LastSeen, &replicaState, &lease.Attempt, &busy)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (replicaState == "deleted" || busy)) {
		return RemovalLease{}, false, nil
	}
	if err != nil {
		return RemovalLease{}, false, fmt.Errorf("lock replica removal: %w", err)
	}
	if drain {
		if blockState != "active" || n.State != "draining" {
			return RemovalLease{}, false, nil
		}
		target, err := targetCopies(ctx, tx, blockID)
		if err != nil {
			return RemovalLease{}, false, err
		}
		var active int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM replicas r JOIN nodes n ON n.id = r.node_id
			WHERE r.block_id = ? AND r.state = 'healthy' AND n.state = 'active'`, blockID).Scan(&active); err != nil {
			return RemovalLease{}, false, err
		}
		if active < target {
			return RemovalLease{}, false, nil
		}
		safe, err := physicalDrainAllowed(ctx, tx, blockID, nodeID)
		if err != nil || !safe {
			return RemovalLease{}, false, err
		}
	} else if blockState != "deleting" {
		return RemovalLease{}, false, nil
	}
	lease.Attempt++
	if _, err := tx.ExecContext(ctx, `UPDATE replicas SET state = 'deleting', generation = ?, lease_until = UTC_TIMESTAMP(6) + INTERVAL 5 MINUTE
		WHERE block_id = ? AND node_id = ?`, lease.Attempt, blockID, nodeID); err != nil {
		return RemovalLease{}, false, fmt.Errorf("claim replica removal: %w", err)
	}
	return lease, true, tx.Commit()
}

func (s *Store) FinishRemoval(ctx context.Context, lease RemovalLease) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE replicas SET state = 'deleted', lease_until = NULL, checked_at = UTC_TIMESTAMP(6)
		WHERE block_id = ? AND node_id = ? AND generation = ? AND state = 'deleting' AND lease_until > UTC_TIMESTAMP(6)`,
		lease.BlockID, lease.Node.ID, lease.Attempt)
	if err := requireAffected(result, err); err != nil {
		return fmt.Errorf("settle replica removal: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE nodes SET used_bytes = used_bytes - ? WHERE id = ?`, lease.bytes, lease.Node.ID); err != nil {
		return fmt.Errorf("release removed replica capacity: %w", err)
	}
	return tx.Commit()
}
