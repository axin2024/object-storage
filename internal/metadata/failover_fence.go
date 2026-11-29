package metadata

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

type FailoverReceipt struct {
	ID         uint64           `json:"exercise_id"`
	Action     string           `json:"action"`
	Site       string           `json:"site_id"`
	Owner      string           `json:"active_site,omitempty"`
	Epoch      uint64           `json:"write_epoch"`
	Checkpoint uint64           `json:"checkpoint"`
	SourceHigh uint64           `json:"source_high_water"`
	Gap        []uint64         `json:"gap_range"`
	Point      uint64           `json:"recovery_point_id,omitempty"`
	Manifest   string           `json:"manifest_hash,omitempty"`
	Isolation  string           `json:"isolation_receipt,omitempty"`
	Promotion  string           `json:"promotion_receipt,omitempty"`
	Reason     string           `json:"reason,omitempty"`
	At         time.Time        `json:"recorded_at"`
	FencedAt   time.Time        `json:"fenced_at"`
	ElapsedMS  int64            `json:"elapsed_ms"`
	CatchUp    *FailoverCatchUp `json:"catch_up,omitempty"`
}

type FailoverCatchUp struct {
	Checkpoint uint64    `json:"checkpoint"`
	StartedAt  time.Time `json:"started_at"`
	At         time.Time `json:"recorded_at"`
	ElapsedMS  int64     `json:"elapsed_ms"`
}

type FenceInput struct {
	Epoch  uint64 `json:"expected_epoch"`
	Reason string `json:"reason"`
}

type isolationClaim struct {
	Pair      string    `json:"pair_id"`
	Writer    string    `json:"writer_site"`
	Receiver  string    `json:"receiving_site"`
	Epoch     uint64    `json:"write_epoch"`
	High      uint64    `json:"source_high_water"`
	IssuedAt  time.Time `json:"issued_at"`
	ExpiresAt time.Time `json:"expires_at"`
	Request   string    `json:"request_key"`
}

type FailoverInputError struct {
	Field string
}

func (e *FailoverInputError) Error() string { return "invalid failover input field " + e.Field }

type FailoverStateError struct {
	Rule ReplicationRule
}

func (e *FailoverStateError) Error() string { return "replication role, epoch or checkpoint changed" }

func (s *Store) FenceWriter(ctx context.Context, actor Principal, bucket, key string, input FenceInput) (FailoverReceipt, error) {
	if input.Epoch == 0 {
		return FailoverReceipt{}, &FailoverInputError{"expected_epoch"}
	}
	input.Reason = strings.TrimSpace(input.Reason)
	if input.Reason == "" || len(input.Reason) > 512 {
		return FailoverReceipt{}, &FailoverInputError{"reason"}
	}
	return s.failoverOperation(ctx, actor, bucket, key, "fence", input,
		func(tx *sql.Tx, rule ReplicationRule, signer siteSigner, now time.Time) (FailoverReceipt, error) {
			if rule.WriteEpoch != input.Epoch || (rule.Role != "primary" && rule.Role != "isolated") {
				return FailoverReceipt{}, &FailoverStateError{Rule: rule}
			}
			catchUp, err := fenceCatchUp(ctx, tx, rule, now)
			if err != nil {
				return FailoverReceipt{}, err
			}
			if rule.Role == "primary" {
				if _, err := tx.ExecContext(ctx, `UPDATE storage_replication_rules SET role='isolated',rule_rev=rule_rev+1
					WHERE bucket_id=?`, rule.BucketID); err != nil {
					return FailoverReceipt{}, err
				}
			}
			claim := isolationClaim{Pair: rule.ID, Writer: rule.Local.ID, Receiver: rule.Peer.ID, Epoch: rule.WriteEpoch,
				High: rule.LocalSequence, IssuedAt: now, ExpiresAt: now.Add(15 * time.Minute), Request: key}
			proof, err := signSiteMessage(signer, "isolation", claim)
			return FailoverReceipt{Isolation: proof, Epoch: rule.WriteEpoch, Checkpoint: rule.Acknowledged,
				SourceHigh: rule.LocalSequence, Gap: failoverGap(rule.Acknowledged, rule.LocalSequence), FencedAt: now, Reason: input.Reason,
				CatchUp: catchUp}, err
		})
}

func fenceCatchUp(ctx context.Context, tx *sql.Tx, rule ReplicationRule, now time.Time) (*FailoverCatchUp, error) {
	if rule.Role != "primary" || rule.WriteEpoch == 1 || rule.Acknowledged != rule.LocalSequence || rule.LastCopiedAt == nil {
		return nil, nil
	}
	promoted, _, err := readFailoverReceipt(tx.QueryRowContext(ctx, `SELECT id,request_digest,response FROM storage_failover_events
		WHERE tenant_id=? AND bucket_id=? AND action='promote' ORDER BY id DESC LIMIT 1`, rule.TenantID, rule.BucketID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	confirmed := *rule.LastCopiedAt
	if promoted.Epoch != rule.WriteEpoch || rule.Acknowledged <= promoted.Checkpoint || confirmed.Before(promoted.At) || confirmed.After(now) {
		return nil, nil
	}
	return &FailoverCatchUp{Checkpoint: rule.Acknowledged, StartedAt: promoted.At, At: confirmed,
		ElapsedMS: confirmed.Sub(promoted.At).Milliseconds()}, nil
}

func (s *Store) failoverOperation(ctx context.Context, actor Principal, bucketName, key, action string, input any,
	change func(*sql.Tx, ReplicationRule, siteSigner, time.Time) (FailoverReceipt, error)) (FailoverReceipt, error) {
	if !slug.MatchString(key) {
		return FailoverReceipt{}, &FailoverInputError{"Idempotency-Key"}
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return FailoverReceipt{}, err
	}
	digest := sha256.Sum256(raw)
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return FailoverReceipt{}, err
	}
	defer tx.Rollback()
	bucket, err := lockReplicationBucket(ctx, tx, actor, bucketName)
	if err != nil {
		return FailoverReceipt{}, err
	}
	rule, signer, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
	if err != nil {
		return FailoverReceipt{}, err
	}
	receipt, previous, err := readFailoverReceipt(tx.QueryRowContext(ctx, `SELECT id,request_digest,response FROM storage_failover_events
		WHERE tenant_id=? AND bucket_id=? AND action=? AND request_key=?`, actor.tenant, bucket, action, key))
	if err == nil {
		if !bytes.Equal(previous, digest[:]) {
			return FailoverReceipt{}, ErrConflict
		}
		return receipt, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return FailoverReceipt{}, err
	}
	if rule.PairedAt == nil {
		return FailoverReceipt{}, &FailoverStateError{Rule: rule}
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6)").Scan(&now); err != nil {
		return FailoverReceipt{}, err
	}
	receipt, err = change(tx, rule, signer, now)
	if err != nil {
		return receipt, err
	}
	receipt.Action, receipt.Site, receipt.At = action, rule.Local.ID, now
	body, err := json.Marshal(receipt)
	if err != nil {
		return receipt, err
	}
	row, err := tx.ExecContext(ctx, `INSERT INTO storage_failover_events
		(pair_id,tenant_id,bucket_id,actor_id,action,request_key,request_digest,response)
		VALUES (UNHEX(?),?,?,?,?,?,?,?)`, rule.ID, actor.tenant, bucket, actor.credential, action, key, digest[:], body)
	if err != nil {
		return receipt, err
	}
	id, err := row.LastInsertId()
	if err != nil {
		return receipt, err
	}
	receipt.ID = uint64(id)
	audit := receipt
	audit.Isolation, audit.Promotion = "", ""
	if err := writeAudit(ctx, tx, actor.tenant, &actor.credential, "failover_"+action, receipt.ID, audit); err != nil {
		return receipt, err
	}
	return receipt, tx.Commit()
}

func readFailoverReceipt(row siteRow) (FailoverReceipt, []byte, error) {
	var id uint64
	var raw, digest []byte
	if err := row.Scan(&id, &digest, &raw); err != nil {
		return FailoverReceipt{}, nil, err
	}
	var receipt FailoverReceipt
	err := json.Unmarshal(raw, &receipt)
	receipt.ID = id
	return receipt, digest, err
}

func (s *Store) ReplicationVersion(ctx context.Context, actor Principal, bucketName, pair, site string, sequence uint64) (Version, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return Version{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, actor, bucketName)
	if err != nil {
		return Version{}, err
	}
	rule, _, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.tenant_id=? AND r.bucket_id=?", actor.tenant, bucket))
	if err != nil {
		return Version{}, err
	}
	if rule.PairedAt == nil || pair != rule.ID || site != rule.Local.ID {
		return Version{}, ErrNotFound
	}
	version, err := scanVersion(tx.QueryRowContext(ctx, versionSelect+` WHERE v.tenant_id=? AND v.bucket_id=?
		AND v.bucket_sequence=? AND v.quarantined_at IS NULL`, actor.tenant, bucket, sequence))
	if err != nil {
		return Version{}, err
	}
	return version, tx.Commit()
}

func (s *Store) ListFailoverReceipts(ctx context.Context, actor Principal, bucketName string, before uint64, limit int) ([]FailoverReceipt, error) {
	if limit < 1 || limit > 1000 {
		return nil, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, actor, bucketName)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT id,request_digest,response FROM storage_failover_events WHERE tenant_id=?
		AND bucket_id=? AND (?=0 OR id<?) ORDER BY id DESC LIMIT ?`, actor.tenant, bucket, before, before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]FailoverReceipt, 0)
	for rows.Next() {
		receipt, _, err := readFailoverReceipt(rows)
		if err != nil {
			return nil, err
		}
		if !actor.CanAdmin(bucket) {
			receipt.Isolation, receipt.Promotion = "", ""
		}
		out = append(out, receipt)
	}
	return out, rows.Err()
}
