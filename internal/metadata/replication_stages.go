package metadata

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type replicaStage struct {
	Manifest ReplicaManifest
	epoch    uint64
	digest   []byte
	reserved int64
	verified *time.Time
	version  *uint64
}

type ReplicaBlockStage struct {
	Block
	Replicas  int
	Quorum    int
	Confirmed bool
}

func readReplicaStage(ctx context.Context, tx *sql.Tx, request ReplicaRequest) (replicaStage, error) {
	var stage replicaStage
	var manifest []byte
	err := tx.QueryRowContext(ctx, `SELECT entry,write_epoch,entry_digest,reserved_bytes,validated_at,published_version_id
		FROM storage_replication_stages WHERE pair_id=UNHEX(?) AND source_seq=?`, request.Pair, request.Sequence).
		Scan(&manifest, &stage.epoch, &stage.digest, &stage.reserved, &stage.verified, &stage.version)
	if err != nil {
		return stage, lookupError("read staged replica", err)
	}
	return stage, json.Unmarshal(manifest, &stage.Manifest)
}

func (s *Store) PrepareReplicaVersion(ctx context.Context, request ReplicaRequest, manifest ReplicaManifest) (ReplicaReceipt, error) {
	body, digest, err := manifest.validate()
	if err != nil || request.Sequence != manifest.Sequence {
		return ReplicaReceipt{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ReplicaReceipt{}, err
	}
	defer tx.Rollback()
	rule, signer, err := lockReplicaWrite(ctx, tx, request)
	if err != nil {
		return ReplicaReceipt{}, err
	}
	stage, err := readReplicaStage(ctx, tx, request)
	if err == nil && !bytes.Equal(stage.digest, digest[:]) {
		return ReplicaReceipt{}, ErrConflict
	}
	if errors.Is(err, ErrNotFound) {
		if request.Sequence <= rule.Checkpoint {
			return ReplicaReceipt{}, ErrReplicaSequence
		}
		var reserved int64
		if manifest.PrunedAt == nil {
			reserved = manifest.Size
		}
		if err := reserve(ctx, tx, rule.TenantID, reserved); err != nil {
			return ReplicaReceipt{}, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO storage_replication_stages
			(pair_id,source_seq,tenant_id,bucket_id,write_epoch,entry,entry_digest,reserved_bytes) VALUES (UNHEX(?),?,?,?,?,?,?,?)`,
			request.Pair, request.Sequence, rule.TenantID, rule.BucketID, request.Epoch, body, digest[:], reserved); err != nil {
			return ReplicaReceipt{}, err
		}
		stage = replicaStage{Manifest: manifest, reserved: reserved}
	} else if err != nil {
		return ReplicaReceipt{}, err
	}
	receipt, err := replicaReceipt(ctx, tx, signer, rule, stage)
	if err != nil {
		return ReplicaReceipt{}, err
	}
	return receipt, tx.Commit()
}

func replicaReceipt(ctx context.Context, tx *sql.Tx, signer siteSigner, rule ReplicationRule, stage replicaStage) (ReplicaReceipt, error) {
	out := ReplicaReceipt{Sequence: stage.Manifest.Sequence, Checkpoint: rule.Checkpoint, Missing: []int{}}
	var err error
	out.Ack, err = signSiteMessage(signer, "replica-ack", replicaAck{Pair: rule.ID, Epoch: rule.WriteEpoch, Checkpoint: rule.Checkpoint})
	if err != nil {
		return out, err
	}
	if stage.version != nil {
		out.LocalVersion = *stage.version
		return out, nil
	}
	out.Missing, err = missingReplicaParts(ctx, tx, rule.ID, stage)
	return out, err
}

func missingReplicaParts(ctx context.Context, tx *sql.Tx, pair string, stage replicaStage) ([]int, error) {
	missing := []int{}
	if len(stage.Manifest.Parts) == 0 {
		return missing, nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT part_number FROM storage_replication_stage_parts
		WHERE pair_id=UNHEX(?) AND source_seq=? AND confirmed_at IS NOT NULL ORDER BY part_number`, pair, stage.Manifest.Sequence)
	if err != nil {
		return missing, err
	}
	defer rows.Close()
	number := 1
	for rows.Next() {
		var have int
		if err := rows.Scan(&have); err != nil {
			return missing, err
		}
		for ; number < have; number++ {
			missing = append(missing, number)
		}
		number++
	}
	for ; number <= len(stage.Manifest.Parts); number++ {
		missing = append(missing, number)
	}
	return missing, rows.Err()
}

func (s *Store) StageReplicaPart(ctx context.Context, request ReplicaRequest, size int64) (ReplicaBlockStage, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ReplicaBlockStage{}, err
	}
	defer tx.Rollback()
	rule, _, err := lockReplicaWrite(ctx, tx, request)
	if err != nil {
		return ReplicaBlockStage{}, err
	}
	stage, err := readReplicaStage(ctx, tx, request)
	if err != nil {
		return ReplicaBlockStage{}, err
	}
	if request.Part < 1 || request.Part > len(stage.Manifest.Parts) {
		return ReplicaBlockStage{}, ErrInvalid
	}
	part := stage.Manifest.Parts[request.Part-1]
	if request.Digest != part.SHA256 || size != part.Size {
		return ReplicaBlockStage{}, ErrConflict
	}
	if stage.version != nil {
		return ReplicaBlockStage{Confirmed: true}, tx.Commit()
	}
	var out ReplicaBlockStage
	if err := tx.QueryRowContext(ctx, "SELECT replica_count,write_quorum FROM buckets WHERE id=?", rule.BucketID).
		Scan(&out.Replicas, &out.Quorum); err != nil {
		return out, err
	}
	var confirmed bool
	out.Block, err = scanBlock(tx.QueryRowContext(ctx, `SELECT `+blockFields+`,p.confirmed_at IS NOT NULL
		FROM storage_replication_stage_parts p JOIN blocks b ON b.id=p.block_id
		WHERE p.pair_id=UNHEX(?) AND p.source_seq=? AND p.part_number=?`, request.Pair, request.Sequence, request.Part), &confirmed)
	if err == nil {
		out.Confirmed = confirmed
		return out, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	digest, err := replicaDigest(request.Digest)
	if err != nil {
		return out, err
	}
	out.Block, err = ensureBlock(ctx, tx, rule.TenantID, digest, size)
	if err != nil {
		return out, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO storage_replication_stage_parts (pair_id,source_seq,tenant_id,part_number,block_id)
		VALUES (UNHEX(?),?,?,?,?)`, request.Pair, request.Sequence, rule.TenantID, request.Part, out.ID); err != nil {
		return out, err
	}
	return out, tx.Commit()
}

func (s *Store) ConfirmReplicaPart(ctx context.Context, request ReplicaRequest, blockID uint64) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rule, _, err := lockReplicaWrite(ctx, tx, request)
	if err != nil {
		return err
	}
	stage, err := readReplicaStage(ctx, tx, request)
	if err != nil || stage.version != nil {
		return err
	}
	var ok bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM storage_replication_stage_parts p JOIN blocks b ON b.id=p.block_id
		JOIN buckets k ON k.id=? WHERE p.pair_id=UNHEX(?) AND p.source_seq=? AND p.part_number=? AND p.block_id=?
		AND b.state='active' AND
		(SELECT COUNT(*) FROM replicas r JOIN nodes n ON r.node_id=n.id WHERE r.block_id=b.id AND r.state='healthy' AND n.state='active') >= k.write_quorum)`,
		rule.BucketID, request.Pair, request.Sequence, request.Part, blockID).Scan(&ok)
	if err != nil {
		return err
	}
	if !ok {
		return ErrQuorum
	}
	if _, err := tx.ExecContext(ctx, `UPDATE storage_replication_stage_parts SET confirmed_at=COALESCE(confirmed_at,UTC_TIMESTAMP(6))
		WHERE pair_id=UNHEX(?) AND source_seq=? AND part_number=?`, request.Pair, request.Sequence, request.Part); err != nil {
		return err
	}
	return tx.Commit()
}

type ReplicaVerification struct {
	Manifest ReplicaManifest
	Blocks   []Block
	Verified bool
}

func (s *Store) ReplicaVerification(ctx context.Context, request ReplicaRequest) (ReplicaVerification, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return ReplicaVerification{}, err
	}
	defer tx.Rollback()
	stage, err := readReplicaStage(ctx, tx, request)
	if err != nil {
		return ReplicaVerification{}, err
	}
	out := ReplicaVerification{Manifest: stage.Manifest, Verified: stage.verified != nil}
	if stage.verified != nil || len(stage.Manifest.Parts) == 0 {
		return out, tx.Commit()
	}
	rows, err := tx.QueryContext(ctx, `SELECT `+blockFields+`,p.part_number
		FROM storage_replication_stage_parts p JOIN blocks b ON b.id=p.block_id
		WHERE p.pair_id=UNHEX(?) AND p.source_seq=? AND p.confirmed_at IS NOT NULL AND b.state='active' ORDER BY p.part_number`, request.Pair, request.Sequence)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	var missing []int
	for rows.Next() {
		var number int
		block, err := scanBlock(rows, &number)
		if err != nil {
			return out, err
		}
		for next := len(out.Blocks) + len(missing) + 1; next < number; next++ {
			missing = append(missing, next)
		}
		if number > len(stage.Manifest.Parts) || stage.Manifest.Parts[number-1].SHA256 != hex.EncodeToString(block.Blob.Digest[:]) ||
			stage.Manifest.Parts[number-1].Size != block.Size {
			return out, ErrManifest
		}
		out.Blocks = append(out.Blocks, block)
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	for next := len(out.Blocks) + len(missing) + 1; next <= len(stage.Manifest.Parts); next++ {
		missing = append(missing, next)
	}
	if len(missing) != 0 {
		return out, &MissingParts{Numbers: missing}
	}
	if err := rows.Close(); err != nil {
		return out, err
	}
	return out, tx.Commit()
}

func (s *Store) PublishReplicaVersion(ctx context.Context, request ReplicaRequest, checksum *string) (ReplicaReceipt, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ReplicaReceipt{}, err
	}
	defer tx.Rollback()
	rule, signer, err := lockReplicaWrite(ctx, tx, request)
	if err != nil {
		return ReplicaReceipt{}, err
	}
	stage, err := readReplicaStage(ctx, tx, request)
	if err != nil {
		return ReplicaReceipt{}, err
	}
	if stage.verified == nil {
		if stage.Manifest.PrunedAt == nil && stage.Manifest.Kind == "object" {
			if checksum == nil || *checksum != *stage.Manifest.SHA256 {
				return ReplicaReceipt{}, ErrManifest
			}
			var confirmed int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM storage_replication_stage_parts
				WHERE pair_id=UNHEX(?) AND source_seq=? AND confirmed_at IS NOT NULL`, request.Pair, request.Sequence).Scan(&confirmed); err != nil {
				return ReplicaReceipt{}, err
			}
			if confirmed != len(stage.Manifest.Parts) {
				return ReplicaReceipt{}, ErrManifest
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE storage_replication_stages SET validated_at=UTC_TIMESTAMP(6)
			WHERE pair_id=UNHEX(?) AND source_seq=?`, request.Pair, request.Sequence); err != nil {
			return ReplicaReceipt{}, err
		}
	}
	initial := rule.Checkpoint
	for range 64 {
		next := ReplicaRequest{Pair: request.Pair, Sequence: rule.Checkpoint + 1}
		candidate, err := readReplicaStage(ctx, tx, next)
		if errors.Is(err, ErrNotFound) || (err == nil && candidate.verified == nil) {
			break
		}
		if err != nil {
			return ReplicaReceipt{}, err
		}
		versionID, err := publishReplicaStage(ctx, tx, rule, candidate)
		if err != nil {
			return ReplicaReceipt{}, err
		}
		if request.Sequence == next.Sequence {
			stage.version = &versionID
		}
		rule.Checkpoint = next.Sequence
	}
	if rule.Checkpoint != initial {
		if _, err := tx.ExecContext(ctx, `UPDATE storage_replication_rules SET checkpoint_seq=?,last_copied_at=UTC_TIMESTAMP(6),last_error=NULL
			WHERE bucket_id=?`, rule.Checkpoint, rule.BucketID); err != nil {
			return ReplicaReceipt{}, err
		}
	}
	receipt, err := replicaReceipt(ctx, tx, signer, rule, stage)
	if err != nil {
		return ReplicaReceipt{}, err
	}
	return receipt, tx.Commit()
}

func publishReplicaStage(ctx context.Context, tx *sql.Tx, rule ReplicationRule, stage replicaStage) (uint64, error) {
	entry := stage.Manifest
	if entry.Sequence <= rule.Checkpoint || stage.version != nil {
		return 0, ErrReplicaSequence
	}
	head, err := findOrCreateHead(ctx, tx, rule.TenantID, rule.BucketID, entry.Key)
	if err != nil {
		return 0, err
	}
	var digest []byte
	if entry.SHA256 != nil {
		digest, err = hex.DecodeString(*entry.SHA256)
		if err != nil {
			return 0, err
		}
	}
	row, err := tx.ExecContext(ctx, `INSERT INTO object_versions
		(head_id,tenant_id,bucket_id,revision,bucket_sequence,kind,bytes,digest,created_at,pruned_at) VALUES (?,?,?,?,?,?,?,?,?,?)`,
		head.id, rule.TenantID, rule.BucketID, head.revision+1, entry.Sequence, entry.Kind, entry.Size, digest, entry.CreatedAt, entry.PrunedAt)
	if err != nil {
		return 0, fmt.Errorf("publish mirrored version: %w", err)
	}
	id, err := row.LastInsertId()
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE object_heads SET revision=revision+1,current_version_id=? WHERE id=?`, id, head.id); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE bucket_timelines SET sequence=GREATEST(sequence,?) WHERE bucket_id=?`, entry.Sequence, rule.BucketID); err != nil {
		return 0, err
	}
	if len(entry.Parts) > 0 {
		inserted, err := tx.ExecContext(ctx, `INSERT INTO manifest_parts (version_id,tenant_id,part_number,block_id,byte_offset)
			SELECT ?,p.tenant_id,p.part_number,p.block_id,COALESCE(SUM(b.bytes) OVER
			(ORDER BY p.part_number ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0)
			FROM storage_replication_stage_parts p JOIN blocks b ON b.id=p.block_id
			WHERE p.pair_id=UNHEX(?) AND p.source_seq=? AND p.confirmed_at IS NOT NULL`, id, rule.ID, entry.Sequence)
		if err != nil {
			return 0, err
		}
		count, err := inserted.RowsAffected()
		if err != nil || count != int64(len(entry.Parts)) {
			return 0, ErrManifest
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM storage_replication_stage_parts WHERE pair_id=UNHEX(?) AND source_seq=?`, rule.ID, entry.Sequence); err != nil {
			return 0, err
		}
	}
	if stage.reserved > 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE tenants SET reserved_bytes=reserved_bytes-?,retained_bytes=retained_bytes+? WHERE id=?`,
			stage.reserved, stage.reserved, rule.TenantID); err != nil {
			return 0, err
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE storage_replication_stages SET published_version_id=?,reserved_bytes=0
		WHERE pair_id=UNHEX(?) AND source_seq=?`, id, rule.ID, entry.Sequence); err != nil {
		return 0, err
	}
	return uint64(id), nil
}
