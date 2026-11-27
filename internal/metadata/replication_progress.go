package metadata

import (
	"context"
	"database/sql"
	"errors"
)

type ReplicationProgress struct {
	Rule          ReplicationRule `json:"rule"`
	State         string          `json:"state"`
	Next          uint64          `json:"next_seq,omitempty"`
	Processed     uint64          `json:"processed_seq"`
	LastComplete  uint64          `json:"gap_free_seq"`
	LagVersions   uint64          `json:"lag_versions"`
	LagMS         *int64          `json:"oldest_pending_ms,omitempty"`
	MissingParts  []int           `json:"missing_parts"`
	MissingHashes []string        `json:"missing_hashes"`
	RetiredGaps   [][]uint64      `json:"retired_gaps"`
}

func (s *Store) ReplicationProgress(ctx context.Context, principal Principal, bucketName string) (ReplicationProgress, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return ReplicationProgress{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return ReplicationProgress{}, err
	}
	rule, signer, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
	if err != nil {
		return ReplicationProgress{}, err
	}
	out := ReplicationProgress{Rule: rule, State: "caught_up", MissingParts: []int{}, MissingHashes: []string{}, RetiredGaps: [][]uint64{}}
	out.Processed = rule.Acknowledged
	if rule.Role == "standby" {
		out.Processed = rule.Checkpoint
	}
	out.LastComplete = out.Processed
	switch {
	case rule.Role == "isolated":
		out.State = "isolated"
	case rule.PairedAt == nil:
		out.State = "waiting"
	case rule.Role == "primary" && rule.LocalSequence > rule.Acknowledged:
		out.State = "copying"
		err := tx.QueryRowContext(ctx, `SELECT COALESCE(MIN(bucket_sequence),0),COUNT(*),
			GREATEST(0,TIMESTAMPDIFF(MICROSECOND,MIN(created_at),UTC_TIMESTAMP(6)) DIV 1000)
			FROM object_versions WHERE bucket_id=? AND bucket_sequence>? AND quarantined_at IS NULL`,
			bucket, rule.Acknowledged).Scan(&out.Next, &out.LagVersions, &out.LagMS)
		if err != nil {
			return out, err
		}
	case rule.Role == "standby":
		out.State = "standby"
		if rule.Snapshot > rule.Checkpoint {
			out.State, out.LagVersions = "copying", rule.Snapshot-rule.Checkpoint
			out.Next = rule.Checkpoint + 1
		}
		req := ReplicaRequest{Pair: rule.ID, Sequence: rule.Checkpoint + 1}
		stage, err := readReplicaStage(ctx, tx, req)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return out, err
		}
		if err == nil {
			out.State, out.Next = "copying", req.Sequence
			receipt, err := replicaReceipt(ctx, tx, signer, rule, stage)
			if err != nil {
				return out, err
			}
			out.MissingParts = receipt.Missing
			for _, n := range receipt.Missing {
				out.MissingHashes = append(out.MissingHashes, stage.Manifest.Parts[n-1].SHA256)
			}
		}
	}
	if rule.Role == "primary" && (rule.LastError != nil || (out.LagMS != nil && *out.LagMS > 60_000)) {
		out.State = "lagging"
	}
	rows, err := tx.QueryContext(ctx, `SELECT first_seq,last_seq FROM storage_replication_gaps
		WHERE tenant_id=? AND bucket_id=? ORDER BY retired_epoch`, principal.tenant, bucket)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		gap := make([]uint64, 2)
		if err := rows.Scan(&gap[0], &gap[1]); err != nil {
			return out, err
		}
		out.RetiredGaps = append(out.RetiredGaps, gap)
		out.LastComplete = min(out.LastComplete, gap[0]-1)
	}
	return out, rows.Err()
}

func (s *Store) SetReplicationError(ctx context.Context, principal Principal, bucketName string, epoch uint64, failure *string) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	bucket, err := lockReplicationBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE storage_replication_rules SET last_error=?
		WHERE bucket_id=? AND role='primary' AND write_epoch=?`, failure, bucket, epoch)
	if err != nil {
		return err
	}
	return tx.Commit()
}
