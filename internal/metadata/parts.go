package metadata

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"

	"github.com/axin2024/object-storage/internal/node"
)

var (
	ErrPartConflict = errors.New("part already has different content or a different replacement in progress")
	ErrQuorum       = errors.New("verified replica quorum unavailable")
)

type Block struct {
	ID   uint64
	Blob node.Blob
	Size int64
}

type Part struct {
	Number   int    `json:"part_number"`
	Size     int64  `json:"bytes"`
	SHA256   string `json:"sha256"`
	Revision uint64 `json:"revision"`
}

type PartStage struct {
	Block     Block
	Replicas  int
	Quorum    int
	Receipt   *Part
	uploadKey string
	number    int
	stageKey  [16]byte
}

type storedPart struct {
	Part
	blockID uint64
}

// StagePart reserves the replacement and its byte budget before any node I/O.
// The caller must compute the digest from the complete part body first.
func (s *Store) StagePart(ctx context.Context, principal Principal, key string, number int, digest [32]byte, size int64, replace *uint64) (PartStage, error) {
	if number < 1 || number > 10000 || size < 0 || size > node.MaxBlobSize {
		return PartStage{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return PartStage{}, err
	}
	defer tx.Rollback()
	upload, err := lockUpload(ctx, tx, principal, key)
	if err != nil {
		return PartStage{}, err
	}
	if err := upload.ensureOpen(); err != nil {
		return PartStage{}, err
	}
	if err := lockTenant(ctx, tx, upload.tenantID); err != nil {
		return PartStage{}, err
	}
	if _, err := guardBucketWriter(ctx, tx, upload.BucketID, upload.WriteEpoch, true); err != nil {
		return PartStage{}, err
	}
	current, err := loadCurrentPart(ctx, tx, upload.id, number)
	if err != nil {
		return PartStage{}, err
	}
	checksum := hex.EncodeToString(digest[:])
	if current.Revision != 0 && current.SHA256 == checksum && current.Size == size {
		return PartStage{Receipt: &current.Part}, nil
	}
	if (replace != nil && *replace != current.Revision) || (replace == nil && current.Revision != 0) {
		return PartStage{}, ErrPartConflict
	}
	stage := PartStage{uploadKey: upload.Key, number: number, Replicas: int(upload.Replicas), Quorum: int(upload.WriteQuorum)}
	stage.Block.Blob.Tenant = upload.tenantID
	var stageBytes, stagedDigest []byte
	err = tx.QueryRowContext(ctx, `SELECT p.stage_key, b.id, b.digest, b.generation, b.bytes
		FROM part_stages p JOIN blocks b ON b.id = p.block_id WHERE p.upload_id = ? AND p.part_number = ?`, upload.id, number).
		Scan(&stageBytes, &stage.Block.ID, &stagedDigest, &stage.Block.Blob.Generation, &stage.Block.Size)
	if err == nil {
		copy(stage.Block.Blob.Digest[:], stagedDigest)
		copy(stage.stageKey[:], stageBytes)
		if stage.Block.Blob.Digest != digest || stage.Block.Size != size {
			return PartStage{}, ErrPartConflict
		}
		return stage, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return PartStage{}, fmt.Errorf("read staged part: %w", err)
	}
	delta := max(int64(0), size-current.Size)
	var reserveExtra int64
	if upload.PlannedBytes == nil {
		if delta > math.MaxInt64-upload.ReservedBytes {
			return PartStage{}, ErrQuota
		}
		reserveExtra = delta
	} else if delta > upload.ReservedBytes-upload.UploadedBytes-upload.stagedDelta {
		return PartStage{}, ErrQuota
	}
	stage.Block, err = ensureBlock(ctx, tx, upload.tenantID, digest, size)
	if err != nil {
		return PartStage{}, err
	}
	if err := reserve(ctx, tx, upload.tenantID, reserveExtra); err != nil {
		return PartStage{}, err
	}
	rand.Read(stage.stageKey[:])
	if _, err := tx.ExecContext(ctx, `INSERT INTO part_stages (upload_id, part_number, tenant_id, block_id, stage_key, expected_revision, reservation_delta)
		VALUES (?, ?, ?, ?, ?, ?, ?)`, upload.id, number, upload.tenantID, stage.Block.ID, stage.stageKey[:], current.Revision, delta); err != nil {
		return PartStage{}, fmt.Errorf("stage part metadata: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE uploads SET staged_delta = staged_delta + ?, reserved_bytes = reserved_bytes + ? WHERE id = ?`,
		delta, reserveExtra, upload.id); err != nil {
		return PartStage{}, fmt.Errorf("record staged bytes: %w", err)
	}
	return stage, tx.Commit()
}

func (s *Store) ConfirmPart(ctx context.Context, principal Principal, stage PartStage) (Part, error) {
	if stage.Receipt != nil || stage.stageKey == [16]byte{} {
		return Part{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Part{}, err
	}
	defer tx.Rollback()
	upload, err := lockUpload(ctx, tx, principal, stage.uploadKey)
	if err != nil {
		return Part{}, err
	}
	if err := upload.ensureOpen(); err != nil {
		return Part{}, err
	}
	if err := lockTenant(ctx, tx, upload.tenantID); err != nil {
		return Part{}, err
	}
	if _, err := guardBucketWriter(ctx, tx, upload.BucketID, upload.WriteEpoch, true); err != nil {
		return Part{}, err
	}
	current, err := loadCurrentPart(ctx, tx, upload.id, stage.number)
	if err != nil {
		return Part{}, err
	}
	if current.blockID == stage.Block.ID && current.Revision != 0 {
		return current.Part, nil
	}
	var blockID, expectedRevision uint64
	var stagedDelta int64
	err = tx.QueryRowContext(ctx, `SELECT block_id, expected_revision, reservation_delta FROM part_stages WHERE upload_id = ? AND part_number = ? AND stage_key = ?`,
		upload.id, stage.number, stage.stageKey[:]).Scan(&blockID, &expectedRevision, &stagedDelta)
	if errors.Is(err, sql.ErrNoRows) {
		return Part{}, ErrPartConflict
	}
	if err != nil {
		return Part{}, fmt.Errorf("read part reservation: %w", err)
	}
	if blockID != stage.Block.ID || expectedRevision != current.Revision {
		return Part{}, ErrPartConflict
	}
	var size int64
	var checksum string
	if err := tx.QueryRowContext(ctx, `SELECT bytes, LOWER(HEX(digest)) FROM blocks WHERE id = ? AND state = 'active' FOR UPDATE`, blockID).Scan(&size, &checksum); err != nil {
		return Part{}, lookupError("read block for confirmed part", err)
	}
	var ready int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM replicas r JOIN nodes n ON n.id = r.node_id
		WHERE r.block_id = ? AND r.state = 'healthy' AND n.state = 'active'`, blockID).Scan(&ready); err != nil {
		return Part{}, fmt.Errorf("count verified copies: %w", err)
	}
	if ready < int(upload.WriteQuorum) {
		return Part{}, ErrQuorum
	}
	revision := current.Revision + 1
	if _, err := tx.ExecContext(ctx, `INSERT INTO upload_parts (upload_id, part_number, tenant_id, block_id, revision) VALUES (?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE block_id = ?, revision = ?, recorded_at = UTC_TIMESTAMP(6)`,
		upload.id, stage.number, upload.tenantID, blockID, revision, blockID, revision); err != nil {
		return Part{}, fmt.Errorf("activate uploaded part: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM part_stages WHERE upload_id = ? AND part_number = ?`, upload.id, stage.number); err != nil {
		return Part{}, fmt.Errorf("consume part reservation: %w", err)
	}
	if current.blockID != 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE blocks SET last_reference_at = UTC_TIMESTAMP(6) WHERE id = ?`, current.blockID); err != nil {
			return Part{}, fmt.Errorf("record superseded part: %w", err)
		}
	}
	var giveBack int64
	if upload.PlannedBytes == nil {
		giveBack = max(int64(0), current.Size-size)
	}
	if err := release(ctx, tx, upload.tenantID, giveBack); err != nil {
		return Part{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE uploads SET active_bytes = ?, staged_delta = staged_delta - ?, reserved_bytes = reserved_bytes - ? WHERE id = ?`,
		upload.UploadedBytes-current.Size+size, stagedDelta, giveBack, upload.id); err != nil {
		return Part{}, fmt.Errorf("record confirmed bytes: %w", err)
	}
	part := Part{Number: stage.number, Size: size, SHA256: checksum, Revision: revision}
	if err := writeAudit(ctx, tx, upload.tenantID, &principal.credential, "upload_part_confirmed", upload.id, part); err != nil {
		return Part{}, err
	}
	return part, tx.Commit()
}

func (s *Store) ListUploadParts(ctx context.Context, principal Principal, key string, after, limit int) ([]Part, error) {
	if after < 0 || after > 10000 || limit < 1 || limit > 1000 {
		return nil, ErrInvalid
	}
	upload, err := s.GetUpload(ctx, principal, key)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT p.part_number, b.bytes, LOWER(HEX(b.digest)), p.revision
		FROM upload_parts p JOIN blocks b ON b.id = p.block_id WHERE p.upload_id = ? AND p.part_number > ? ORDER BY p.part_number LIMIT ?`, upload.id, after, limit)
	if err != nil {
		return nil, fmt.Errorf("list upload parts: %w", err)
	}
	defer rows.Close()
	parts := make([]Part, 0)
	for rows.Next() {
		var part Part
		if err := rows.Scan(&part.Number, &part.Size, &part.SHA256, &part.Revision); err != nil {
			return nil, fmt.Errorf("decode part receipt: %w", err)
		}
		parts = append(parts, part)
	}
	return parts, rows.Err()
}

func (u Upload) ensureOpen() error {
	if u.Expired {
		return ErrUploadExpired
	}
	if u.State != "open" {
		return ErrUploadClosed
	}
	return nil
}

func loadCurrentPart(ctx context.Context, tx *sql.Tx, upload uint64, number int) (storedPart, error) {
	part := storedPart{Part: Part{Number: number}}
	err := tx.QueryRowContext(ctx, `SELECT p.block_id, b.bytes, LOWER(HEX(b.digest)), p.revision
		FROM upload_parts p JOIN blocks b ON b.id = p.block_id WHERE p.upload_id = ? AND p.part_number = ?`, upload, number).
		Scan(&part.blockID, &part.Size, &part.SHA256, &part.Revision)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return storedPart{}, fmt.Errorf("read current part: %w", err)
	}
	return part, nil
}

func ensureBlock(ctx context.Context, tx *sql.Tx, tenant uint64, digest [32]byte, size int64) (Block, error) {
	block := Block{Blob: node.Blob{Tenant: tenant, Digest: digest, Generation: 1}, Size: size}
	if _, err := tx.ExecContext(ctx, `INSERT INTO block_keys (tenant_id, digest, current_generation) VALUES (?, ?, 1)
		ON DUPLICATE KEY UPDATE current_generation = current_generation`, tenant, digest[:]); err != nil {
		return Block{}, fmt.Errorf("lock content address: %w", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT current_generation FROM block_keys WHERE tenant_id = ? AND digest = ?`, tenant, digest[:]).Scan(&block.Blob.Generation); err != nil {
		return Block{}, fmt.Errorf("read content generation: %w", err)
	}
	var state string
	var bytes int64
	err := tx.QueryRowContext(ctx, `SELECT id, bytes, state FROM blocks WHERE tenant_id = ? AND digest = ? AND generation = ? FOR UPDATE`,
		tenant, digest[:], block.Blob.Generation).Scan(&block.ID, &bytes, &state)
	if err == nil && state == "active" {
		if bytes != size {
			return Block{}, ErrPartConflict
		}
		return block, nil
	}
	if err == nil {
		block.Blob.Generation++
		if _, err := tx.ExecContext(ctx, `UPDATE block_keys SET current_generation = ? WHERE tenant_id = ? AND digest = ?`, block.Blob.Generation, tenant, digest[:]); err != nil {
			return Block{}, fmt.Errorf("advance content generation: %w", err)
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return Block{}, fmt.Errorf("read block generation: %w", err)
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO blocks (tenant_id, digest, generation, bytes) VALUES (?, ?, ?, ?)`, tenant, digest[:], block.Blob.Generation, size)
	if err != nil {
		return Block{}, fmt.Errorf("register block generation: %w", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return Block{}, err
	}
	block.ID = uint64(id)
	return block, nil
}
