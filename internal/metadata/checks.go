package metadata

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/axin2024/object-storage/internal/node"
)

var ErrMaintenanceLease = errors.New("maintenance lease lost")

const committedReference = `(EXISTS(SELECT 1 FROM manifest_parts p WHERE p.block_id = b.id)
	OR EXISTS(SELECT 1 FROM upload_parts p WHERE p.block_id = b.id))`
const anyReference = `(` + committedReference + ` OR EXISTS(SELECT 1 FROM part_stages p WHERE p.block_id = b.id)
	OR EXISTS(SELECT 1 FROM storage_replication_stage_parts p WHERE p.block_id=b.id))`

const blockFields = `b.id, b.tenant_id, b.digest, b.generation, b.bytes`

type CheckLease struct {
	Block
	Attempt uint64
	Target  int
}

type CheckResult struct {
	BlockID uint64 `json:"block_id"`
	Attempt uint64 `json:"attempt"`
	State   string `json:"state"`
	Target  int    `json:"target_copies"`
	Healthy int    `json:"healthy_copies"`
}

func (s *Store) ClaimCheck(ctx context.Context) (CheckLease, bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return CheckLease{}, false, err
	}
	defer tx.Rollback()
	claim := CheckLease{}
	row := tx.QueryRowContext(ctx, `SELECT `+blockFields+`, b.check_attempt FROM blocks b
		WHERE b.state = 'active' AND b.next_check_at <= UTC_TIMESTAMP(6)
		AND (b.check_lease_until IS NULL OR b.check_lease_until <= UTC_TIMESTAMP(6)) AND `+anyReference+`
		ORDER BY b.next_check_at, b.id LIMIT 1 FOR UPDATE SKIP LOCKED`)
	claim.Block, err = scanBlock(row, &claim.Attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return CheckLease{}, false, nil
	}
	if err != nil {
		return CheckLease{}, false, err
	}
	claim.Target, err = targetCopies(ctx, tx, claim.ID)
	if err != nil {
		return CheckLease{}, false, err
	}
	claim.Attempt++
	if _, err := tx.ExecContext(ctx, `UPDATE blocks SET check_attempt = ?, check_lease_until = UTC_TIMESTAMP(6) + INTERVAL 10 MINUTE
		WHERE id = ?`, claim.Attempt, claim.ID); err != nil {
		return CheckLease{}, false, fmt.Errorf("claim block check: %w", err)
	}
	return claim, true, tx.Commit()
}

func (s *Store) FinishCheck(ctx context.Context, claim CheckLease, healthy int, readable bool, mismatches []string) (CheckResult, error) {
	if claim.ID == 0 || claim.Attempt == 0 || healthy < 0 {
		return CheckResult{}, ErrInvalid
	}
	result := CheckResult{BlockID: claim.ID, Attempt: claim.Attempt, Target: claim.Target, Healthy: healthy, State: "healthy"}
	delay := 24 * time.Hour
	if !readable && claim.Target > 0 {
		result.State, delay = "unrecoverable", 10*time.Minute
	} else if healthy < claim.Target {
		result.State, delay = "degraded", time.Minute
	}
	var mismatchAttempt *uint64
	var observed []byte
	if len(mismatches) > 0 {
		encoded, err := json.Marshal(mismatches)
		if err != nil {
			return CheckResult{}, fmt.Errorf("encode observed digests: %w", err)
		}
		observed = encoded
		mismatchAttempt = &claim.Attempt
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return CheckResult{}, err
	}
	defer tx.Rollback()
	update, err := tx.ExecContext(ctx, `UPDATE blocks SET last_check_state = ?, check_lease_until = NULL,
		last_mismatch_attempt = COALESCE(?, last_mismatch_attempt),
		next_check_at = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)) WHERE id = ? AND state = 'active'
		AND check_attempt = ? AND check_lease_until > UTC_TIMESTAMP(6)`, result.State, mismatchAttempt, int64(delay.Seconds()), claim.ID, claim.Attempt)
	if err := requireAffected(update, err); err != nil {
		return CheckResult{}, fmt.Errorf("settle block check: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO block_checks (block_id, attempt, state, target_copies, healthy_copies, observed_mismatches)
		VALUES (?, ?, ?, ?, ?, ?)`, claim.ID, claim.Attempt, result.State, claim.Target, healthy, observed); err != nil {
		return CheckResult{}, fmt.Errorf("record block check: %w", err)
	}
	return result, tx.Commit()
}

func (s *Store) ScheduleCheck(ctx context.Context, blockID uint64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE blocks SET next_check_at = LEAST(next_check_at, UTC_TIMESTAMP(6))
		WHERE id = ? AND state = 'active' AND check_lease_until IS NULL
		AND (last_check_state IS NULL OR last_check_state = 'healthy')`, blockID)
	return err
}

func targetCopies(ctx context.Context, tx *sql.Tx, block uint64) (int, error) {
	var target int
	err := tx.QueryRowContext(ctx, `SELECT GREATEST(
		COALESCE((SELECT MAX(b.replica_count) FROM manifest_parts p JOIN object_versions v ON v.id = p.version_id
			JOIN buckets b ON b.id = v.bucket_id WHERE p.block_id = ?), 0),
		COALESCE((SELECT MAX(u.replica_count) FROM upload_parts p JOIN uploads u ON u.id = p.upload_id WHERE p.block_id = ?), 0),
		COALESCE((SELECT MAX(u.replica_count) FROM part_stages p JOIN uploads u ON u.id = p.upload_id WHERE p.block_id = ?), 0)
	)`, block, block, block).Scan(&target)
	return target, err
}

func scanBlock(row interface{ Scan(...any) error }, extra ...any) (Block, error) {
	var block Block
	var digest []byte
	err := row.Scan(append([]any{&block.ID, &block.Blob.Tenant, &digest, &block.Blob.Generation, &block.Size}, extra...)...)
	if err != nil {
		return Block{}, err
	}
	if len(digest) != len(block.Blob.Digest) || block.Size < 0 || block.Size > node.MaxBlobSize {
		return Block{}, errors.New("invalid persisted block")
	}
	copy(block.Blob.Digest[:], digest)
	return block, nil
}

func requireAffected(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrMaintenanceLease
	}
	return nil
}
