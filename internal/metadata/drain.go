package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

type DrainStatus struct {
	NodeID    uint64     `json:"node_id"`
	NodeName  string     `json:"node_name"`
	State     string     `json:"state"`
	Remaining int64      `json:"remaining_replicas"`
	StartedAt *time.Time `json:"started_at,omitempty"`
	RetiredAt *time.Time `json:"retired_at,omitempty"`
}

type DrainLease struct {
	NodeID  uint64
	Attempt uint64
	Block   Block
	Target  int
}

func (s *Store) StartDrain(ctx context.Context, name string) (DrainStatus, error) {
	if !slug.MatchString(name) {
		return DrainStatus{}, ErrInvalid
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE nodes SET state = 'draining', drain_started_at = UTC_TIMESTAMP(6),
		next_drain_at = UTC_TIMESTAMP(6) WHERE name = ? AND state = 'active'`, name); err != nil {
		return DrainStatus{}, fmt.Errorf("start node drain: %w", err)
	}
	return s.DrainStatus(ctx, name)
}

func (s *Store) DrainStatus(ctx context.Context, name string) (DrainStatus, error) {
	if !slug.MatchString(name) {
		return DrainStatus{}, ErrInvalid
	}
	return readDrainStatus(s.db.QueryRowContext(ctx, drainStatusSelect+` WHERE n.name = ?`, name))
}

const drainStatusSelect = `SELECT n.id, n.name, n.state, n.drain_started_at, n.retired_at,
	(SELECT COUNT(*) FROM replicas r WHERE r.node_id = n.id AND r.state != 'deleted') FROM nodes n`

func readDrainStatus(row *sql.Row) (DrainStatus, error) {
	var status DrainStatus
	if err := row.Scan(&status.NodeID, &status.NodeName, &status.State, &status.StartedAt, &status.RetiredAt, &status.Remaining); err != nil {
		return DrainStatus{}, lookupError("read node drain", err)
	}
	return status, nil
}

func (s *Store) ClaimDrain(ctx context.Context) (DrainLease, bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return DrainLease{}, false, err
	}
	defer tx.Rollback()
	var lease DrainLease
	var cursor uint64
	err = tx.QueryRowContext(ctx, `SELECT id, drain_attempt, drain_cursor FROM nodes WHERE state = 'draining'
		AND next_drain_at <= UTC_TIMESTAMP(6) AND (drain_lease_until IS NULL OR drain_lease_until <= UTC_TIMESTAMP(6))
		ORDER BY next_drain_at, id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&lease.NodeID, &lease.Attempt, &cursor)
	if errors.Is(err, sql.ErrNoRows) {
		return DrainLease{}, false, nil
	}
	if err != nil {
		return DrainLease{}, false, fmt.Errorf("claim node drain: %w", err)
	}
	lease.Block, err = scanBlock(tx.QueryRowContext(ctx, `SELECT `+blockFields+` FROM replicas r JOIN blocks b ON b.id = r.block_id
		WHERE r.node_id = ? AND r.state != 'deleted' AND (r.lease_until IS NULL OR r.lease_until <= UTC_TIMESTAMP(6))
		AND b.state = 'active' ORDER BY (b.id <= ?), b.id LIMIT 1`, lease.NodeID, cursor))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return DrainLease{}, false, fmt.Errorf("find replica for node drain: %w", err)
	}
	if lease.Block.ID != 0 {
		lease.Target, err = targetCopies(ctx, tx, lease.Block.ID)
		if err != nil {
			return DrainLease{}, false, err
		}
	}
	lease.Attempt++
	if _, err := tx.ExecContext(ctx, `UPDATE nodes SET drain_attempt = ?, drain_cursor = ?,
		drain_lease_until = UTC_TIMESTAMP(6) + INTERVAL 10 MINUTE WHERE id = ?`, lease.Attempt, lease.Block.ID, lease.NodeID); err != nil {
		return DrainLease{}, false, err
	}
	return lease, true, tx.Commit()
}

func (s *Store) FinishDrain(ctx context.Context, lease DrainLease, progressed bool) (DrainStatus, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return DrainStatus{}, err
	}
	defer tx.Rollback()
	var id uint64
	err = tx.QueryRowContext(ctx, `SELECT id FROM nodes WHERE id = ? AND state = 'draining' AND drain_attempt = ?
		AND drain_lease_until > UTC_TIMESTAMP(6) FOR UPDATE`, lease.NodeID, lease.Attempt).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return DrainStatus{}, ErrMaintenanceLease
	}
	if err != nil {
		return DrainStatus{}, err
	}
	status, err := readDrainStatus(tx.QueryRowContext(ctx, drainStatusSelect+` WHERE n.id = ?`, id))
	if err != nil {
		return DrainStatus{}, err
	}
	switch {
	case status.Remaining == 0:
		if _, err := tx.ExecContext(ctx, `UPDATE nodes SET state = 'retired', retired_at = UTC_TIMESTAMP(6),
			next_drain_at = NULL, drain_lease_until = NULL WHERE id = ?`, id); err != nil {
			return DrainStatus{}, err
		}
		status, err = readDrainStatus(tx.QueryRowContext(ctx, drainStatusSelect+` WHERE n.id = ?`, id))
		if err != nil {
			return DrainStatus{}, err
		}
	default:
		delay := 5
		if progressed {
			delay = 0
		}
		if _, err := tx.ExecContext(ctx, `UPDATE nodes SET drain_lease_until = NULL,
			next_drain_at = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)) WHERE id = ?`, delay, id); err != nil {
			return DrainStatus{}, err
		}
	}
	return status, tx.Commit()
}
