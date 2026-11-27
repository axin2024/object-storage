package metadata

import (
	"context"
	"database/sql"
	"math"
	"slices"
	"time"
)

type PromoteInput struct {
	Epoch     uint64   `json:"expected_epoch"`
	Isolation string   `json:"isolation_receipt"`
	Gap       []uint64 `json:"accepted_gap"`
}

type RejoinInput struct {
	Epoch     uint64 `json:"expected_epoch"`
	Promotion string `json:"promotion_receipt"`
}

type promotionClaim struct {
	Pair       string    `json:"pair_id"`
	OldSite    string    `json:"previous_site"`
	Writer     string    `json:"writer_site"`
	OldEpoch   uint64    `json:"previous_epoch"`
	Epoch      uint64    `json:"write_epoch"`
	Checkpoint uint64    `json:"checkpoint_seq"`
	High       uint64    `json:"source_high_water"`
	Manifest   string    `json:"manifest_hash"`
	Gap        []uint64  `json:"gap_range"`
	FencedAt   time.Time `json:"fenced_at"`
	PromotedAt time.Time `json:"promoted_at"`
}

type FailoverPreview struct {
	Point             RecoveryPoint   `json:"point"`
	Rule              ReplicationRule `json:"rule"`
	KnownSourceHigh   uint64          `json:"known_source_high_water"`
	Gap               []uint64        `json:"gap_range"`
	ConfirmedReadable uint64          `json:"confirmed_objects"`
	IsolationVerified bool            `json:"isolation_verified"`
	CanPromote        bool            `json:"can_promote"`
}

func failoverGap(checkpoint, high uint64) []uint64 {
	if high <= checkpoint {
		return []uint64{}
	}
	return []uint64{checkpoint + 1, high}
}

func validIsolation(rule ReplicationRule, token string, now time.Time) (isolationClaim, bool) {
	var proof isolationClaim
	ok := verifySiteMessage(rule.Peer, "isolation", token, &proof) && proof.Pair == rule.ID && proof.Writer == rule.Peer.ID &&
		proof.Receiver == rule.Local.ID && proof.Epoch == rule.WriteEpoch && proof.High >= rule.Checkpoint &&
		proof.ExpiresAt.After(now) && proof.IssuedAt.Before(now.Add(time.Minute)) && proof.ExpiresAt.Sub(proof.IssuedAt) == 15*time.Minute
	return proof, ok
}

func (s *Store) PreviewFailover(ctx context.Context, actor Principal, bucketName string, pointID, sourceHigh uint64, isolation string) (FailoverPreview, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return FailoverPreview{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, actor, bucketName)
	if err != nil {
		return FailoverPreview{}, err
	}
	point, err := readRecoveryPoint(ctx, tx, actor.tenant, bucket, pointID, false)
	if err != nil {
		return FailoverPreview{}, err
	}
	rule, _, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
	if err != nil {
		return FailoverPreview{}, err
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6)").Scan(&now); err != nil {
		return FailoverPreview{}, err
	}
	proof, verified := validIsolation(rule, isolation, now)
	if verified {
		sourceHigh = proof.High
	}
	return FailoverPreview{Point: point, Rule: rule, KnownSourceHigh: sourceHigh, Gap: failoverGap(point.Checkpoint, sourceHigh),
		ConfirmedReadable: point.Objects, IsolationVerified: verified, CanPromote: verified && actor.CanAdmin(bucket) && promotablePoint(rule, point)}, nil
}

func promotablePoint(rule ReplicationRule, point RecoveryPoint) bool {
	return rule.Role == "standby" && point.State == "verified" && point.Active && point.Prefix == "" &&
		point.Epoch == rule.WriteEpoch && point.Checkpoint == rule.Checkpoint
}

func (s *Store) PromoteRecoveryPoint(ctx context.Context, actor Principal, bucket, key string, pointID uint64, input PromoteInput) (FailoverReceipt, error) {
	if pointID == 0 {
		return FailoverReceipt{}, &FailoverInputError{"recovery_point_id"}
	}
	if input.Epoch == 0 || input.Epoch == math.MaxUint64 {
		return FailoverReceipt{}, &FailoverInputError{"expected_epoch"}
	}
	if input.Isolation == "" || len(input.Isolation) > 8192 {
		return FailoverReceipt{}, &FailoverInputError{"isolation_receipt"}
	}
	if input.Gap == nil || (len(input.Gap) != 0 && (len(input.Gap) != 2 || input.Gap[0] == 0 || input.Gap[1] < input.Gap[0])) {
		return FailoverReceipt{}, &FailoverInputError{"accepted_gap"}
	}
	return s.failoverOperation(ctx, actor, bucket, key, "promote", struct {
		Point uint64 `json:"recovery_point_id"`
		PromoteInput
	}{pointID, input}, func(tx *sql.Tx, rule ReplicationRule, signer siteSigner, now time.Time) (FailoverReceipt, error) {
		point, err := readRecoveryPoint(ctx, tx, actor.tenant, rule.BucketID, pointID, true)
		if err != nil {
			return FailoverReceipt{}, err
		}
		proof, verified := validIsolation(rule, input.Isolation, now)
		if !verified || rule.WriteEpoch != input.Epoch || !promotablePoint(rule, point) {
			return FailoverReceipt{}, &FailoverStateError{Rule: rule}
		}
		gap := failoverGap(point.Checkpoint, proof.High)
		if !slices.Equal(input.Gap, gap) {
			return FailoverReceipt{}, &FailoverStateError{Rule: rule}
		}
		if err := settleUnpublishedReplication(ctx, tx, rule); err != nil {
			return FailoverReceipt{}, err
		}
		if err := recordReplicationGap(ctx, tx, rule, gap); err != nil {
			return FailoverReceipt{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE bucket_timelines SET sequence=? WHERE bucket_id=?`, proof.High, rule.BucketID); err != nil {
			return FailoverReceipt{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE storage_replication_rules SET role='primary',write_epoch=write_epoch+1,rule_rev=rule_rev+1,
			acknowledged_seq=?,last_error=NULL WHERE bucket_id=?`, point.Checkpoint, rule.BucketID); err != nil {
			return FailoverReceipt{}, err
		}
		claim := promotionClaim{Pair: rule.ID, OldSite: proof.Writer, Writer: rule.Local.ID, OldEpoch: proof.Epoch, Epoch: proof.Epoch + 1,
			Checkpoint: point.Checkpoint, High: proof.High, Manifest: point.Manifest, Gap: gap, FencedAt: proof.IssuedAt, PromotedAt: now}
		signed, err := signSiteMessage(signer, "promotion", claim)
		return FailoverReceipt{Owner: rule.Local.ID, Epoch: claim.Epoch, Checkpoint: point.Checkpoint, SourceHigh: proof.High,
			Gap: gap, Point: point.ID, Manifest: point.Manifest, Promotion: signed, FencedAt: proof.IssuedAt,
			ElapsedMS: max(0, now.Sub(proof.IssuedAt).Milliseconds())}, err
	})
}

func (s *Store) RejoinStandby(ctx context.Context, actor Principal, bucket, key string, input RejoinInput) (FailoverReceipt, error) {
	if input.Epoch == 0 || input.Epoch == math.MaxUint64 {
		return FailoverReceipt{}, &FailoverInputError{"expected_epoch"}
	}
	if input.Promotion == "" || len(input.Promotion) > 8192 {
		return FailoverReceipt{}, &FailoverInputError{"promotion_receipt"}
	}
	return s.failoverOperation(ctx, actor, bucket, key, "rejoin", input,
		func(tx *sql.Tx, rule ReplicationRule, _ siteSigner, now time.Time) (FailoverReceipt, error) {
			var proof promotionClaim
			if rule.Role != "isolated" || rule.WriteEpoch != input.Epoch || !verifySiteMessage(rule.Peer, "promotion", input.Promotion, &proof) ||
				proof.Pair != rule.ID || proof.OldSite != rule.Local.ID || proof.Writer != rule.Peer.ID || proof.OldEpoch != rule.WriteEpoch ||
				proof.Epoch != rule.WriteEpoch+1 || proof.High != rule.LocalSequence || proof.Checkpoint > proof.High ||
				!slices.Equal(proof.Gap, failoverGap(proof.Checkpoint, proof.High)) {
				return FailoverReceipt{}, &FailoverStateError{Rule: rule}
			}
			if err := settleUnpublishedReplication(ctx, tx, rule); err != nil {
				return FailoverReceipt{}, err
			}
			if err := recordReplicationGap(ctx, tx, rule, proof.Gap); err != nil {
				return FailoverReceipt{}, err
			}
			if len(proof.Gap) > 0 {
				if err := quarantineVersions(ctx, tx, rule, proof.Gap[0], proof.Gap[1]); err != nil {
					return FailoverReceipt{}, err
				}
			}
			if _, err := tx.ExecContext(ctx, `UPDATE storage_replication_rules SET role='standby',write_epoch=?,rule_rev=rule_rev+1,
				checkpoint_seq=?,acknowledged_seq=?,last_error=NULL WHERE bucket_id=?`, proof.Epoch, proof.High, proof.High, rule.BucketID); err != nil {
				return FailoverReceipt{}, err
			}
			return FailoverReceipt{Owner: rule.Peer.ID, Epoch: proof.Epoch, Checkpoint: proof.High, SourceHigh: proof.High,
				Gap: proof.Gap, Manifest: proof.Manifest, FencedAt: proof.FencedAt, ElapsedMS: max(0, now.Sub(proof.FencedAt).Milliseconds())}, nil
		})
}

func recordReplicationGap(ctx context.Context, tx *sql.Tx, rule ReplicationRule, gap []uint64) error {
	if len(gap) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO storage_replication_gaps (pair_id,tenant_id,bucket_id,retired_epoch,first_seq,last_seq)
		VALUES (UNHEX(?),?,?,?,?,?)`, rule.ID, rule.TenantID, rule.BucketID, rule.WriteEpoch, gap[0], gap[1])
	return err
}

func quarantineVersions(ctx context.Context, tx *sql.Tx, rule ReplicationRule, first, last uint64) error {
	if _, err := tx.ExecContext(ctx, `UPDATE object_versions SET quarantined_at=UTC_TIMESTAMP(6)
		WHERE tenant_id=? AND bucket_id=? AND bucket_sequence BETWEEN ? AND ?`, rule.TenantID, rule.BucketID, first, last); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE object_heads h JOIN object_versions cur ON cur.id=h.current_version_id
		SET h.current_version_id=(SELECT prior.id FROM object_versions prior WHERE prior.head_id=h.id AND prior.quarantined_at IS NULL
			ORDER BY prior.bucket_sequence DESC LIMIT 1)
		WHERE h.tenant_id=? AND h.bucket_id=? AND cur.quarantined_at IS NOT NULL`, rule.TenantID, rule.BucketID)
	return err
}

func settleUnpublishedReplication(ctx context.Context, tx *sql.Tx, rule ReplicationRule) error {
	if _, err := tx.ExecContext(ctx, `UPDATE blocks b JOIN storage_replication_stage_parts p ON p.block_id=b.id
		JOIN storage_replication_stages s ON s.pair_id=p.pair_id AND s.source_seq=p.source_seq
		SET b.last_reference_at=UTC_TIMESTAMP(6) WHERE s.pair_id=UNHEX(?) AND s.published_version_id IS NULL`, rule.ID); err != nil {
		return err
	}
	var reserved int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(reserved_bytes),0) FROM storage_replication_stages
		WHERE pair_id=UNHEX(?) AND published_version_id IS NULL`, rule.ID).Scan(&reserved); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE p FROM storage_replication_stage_parts p
		JOIN storage_replication_stages s ON s.pair_id=p.pair_id AND s.source_seq=p.source_seq
		WHERE s.pair_id=UNHEX(?) AND s.published_version_id IS NULL`, rule.ID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM storage_replication_stages WHERE pair_id=UNHEX(?) AND published_version_id IS NULL`, rule.ID); err != nil {
		return err
	}
	if reserved == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, "UPDATE tenants SET reserved_bytes=reserved_bytes-? WHERE id=?", reserved, rule.TenantID)
	return err
}
