package metadata

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/axin2024/object-storage/internal/node"
)

var (
	ErrCondition = errors.New("object version condition failed")
	ErrManifest  = errors.New("upload manifest changed or differs from the prior completion request")
)

type MissingParts struct{ Numbers []int }

func (e *MissingParts) Error() string { return "upload manifest references missing parts" }

type CompletionPart struct {
	Number int    `json:"part_number"`
	SHA256 string `json:"sha256"`
}

type CompletionRequest struct {
	ExpectedVersion *uint64          `json:"expected_version,omitempty"`
	Parts           []CompletionPart `json:"parts"`
}

type Version struct {
	ID        uint64     `json:"version_id"`
	BucketID  uint64     `json:"bucket_id"`
	ObjectKey string     `json:"object_key"`
	Revision  uint64     `json:"revision"`
	Kind      string     `json:"kind"`
	Bytes     int64      `json:"bytes"`
	SHA256    *string    `json:"sha256,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
	PrunedAt  *time.Time `json:"pruned_at,omitempty"`
	sequence  uint64
}

type CompletionPlan struct {
	Blocks      []Block
	Quorum      int
	Published   *Version
	uploadKey   string
	request     CompletionRequest
	fingerprint [32]byte
	revisions   []uint64
	bytes       int64
}

func (s *Store) PlanCompletion(ctx context.Context, principal Principal, uploadKey string, request CompletionRequest) (CompletionPlan, error) {
	request, fingerprint, err := normalizeCompletion(request)
	if err != nil {
		return CompletionPlan{}, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return CompletionPlan{}, err
	}
	defer tx.Rollback()
	upload, err := lockUpload(ctx, tx, principal, uploadKey)
	if err != nil {
		return CompletionPlan{}, err
	}
	return loadCompletion(ctx, tx, upload, request, fingerprint)
}

func (s *Store) PublishCompletion(ctx context.Context, principal Principal, plan CompletionPlan, digest [32]byte) (Version, error) {
	if plan.Published != nil || plan.uploadKey == "" || len(plan.Blocks) == 0 {
		return Version{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Version{}, err
	}
	defer tx.Rollback()
	upload, err := lockUpload(ctx, tx, principal, plan.uploadKey)
	if err != nil {
		return Version{}, err
	}
	actual, err := loadCompletion(ctx, tx, upload, plan.request, plan.fingerprint)
	if err != nil {
		return Version{}, err
	}
	if actual.Published != nil {
		return *actual.Published, nil
	}
	if len(actual.Blocks) != len(plan.Blocks) || len(actual.revisions) != len(plan.revisions) {
		return Version{}, ErrManifest
	}
	for i, current := range actual.Blocks {
		if current != plan.Blocks[i] || actual.revisions[i] != plan.revisions[i] {
			return Version{}, ErrManifest
		}
	}
	var deficit bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM upload_parts p WHERE p.upload_id = ? AND p.part_number <= ?
		AND (SELECT COUNT(*) FROM replicas r JOIN nodes n ON r.node_id = n.id
		WHERE r.block_id = p.block_id AND r.state = 'healthy' AND n.state = 'active') < ?)`,
		upload.id, len(actual.Blocks), actual.Quorum).Scan(&deficit); err != nil {
		return Version{}, fmt.Errorf("check manifest write quorum: %w", err)
	}
	if deficit {
		return Version{}, ErrQuorum
	}
	if err := lockTenant(ctx, tx, upload.tenantID); err != nil {
		return Version{}, err
	}
	if _, err := guardBucketWriter(ctx, tx, upload.BucketID, upload.WriteEpoch, true); err != nil {
		return Version{}, err
	}
	head, err := findOrCreateHead(ctx, tx, upload.tenantID, upload.BucketID, upload.ObjectKey)
	if err != nil {
		return Version{}, err
	}
	if err := checkCondition(head, plan.request.ExpectedVersion); err != nil {
		return Version{}, err
	}
	version, err := insertVersion(ctx, tx, head, "object", actual.bytes, digest[:])
	if err != nil {
		return Version{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO manifest_parts (version_id, tenant_id, part_number, block_id, byte_offset)
		SELECT ?, p.tenant_id, p.part_number, p.block_id,
		COALESCE(SUM(b.bytes) OVER (ORDER BY p.part_number ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0)
		FROM upload_parts p JOIN blocks b ON b.id = p.block_id WHERE p.upload_id = ? AND p.part_number <= ?`, version.ID, upload.id, len(actual.Blocks)); err != nil {
		return Version{}, fmt.Errorf("publish object manifest: %w", err)
	}
	if err := detachUploadBlocks(ctx, tx, upload.id); err != nil {
		return Version{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tenants SET reserved_bytes = reserved_bytes - ?, retained_bytes = retained_bytes + ? WHERE id = ?`,
		upload.ReservedBytes, actual.bytes, upload.tenantID); err != nil {
		return Version{}, fmt.Errorf("convert upload reservation to retained bytes: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE uploads SET state = 'published', finished_at = UTC_TIMESTAMP(6), reserved_bytes = 0,
		active_bytes = 0, staged_delta = 0, completed_version_id = ?, completion_digest = ? WHERE id = ?`, version.ID, plan.fingerprint[:], upload.id); err != nil {
		return Version{}, fmt.Errorf("store completion receipt: %w", err)
	}
	if err := writeAudit(ctx, tx, upload.tenantID, &principal.credential, "object_published", version.ID, version); err != nil {
		return Version{}, err
	}
	return version, tx.Commit()
}

func normalizeCompletion(request CompletionRequest) (CompletionRequest, [32]byte, error) {
	if len(request.Parts) < 1 || len(request.Parts) > 10000 {
		return CompletionRequest{}, [32]byte{}, ErrInvalid
	}
	normalized := CompletionRequest{Parts: make([]CompletionPart, 0, len(request.Parts))}
	if request.ExpectedVersion != nil {
		value := *request.ExpectedVersion
		normalized.ExpectedVersion = &value
	}
	for index, part := range request.Parts {
		digest, err := hex.DecodeString(part.SHA256)
		if part.Number != index+1 || err != nil || len(digest) != sha256.Size {
			return CompletionRequest{}, [32]byte{}, ErrInvalid
		}
		normalized.Parts = append(normalized.Parts, CompletionPart{part.Number, hex.EncodeToString(digest)})
	}
	encoded, err := json.Marshal(normalized)
	return normalized, sha256.Sum256(encoded), err
}

func loadCompletion(ctx context.Context, tx *sql.Tx, upload Upload, request CompletionRequest, fingerprint [32]byte) (CompletionPlan, error) {
	plan := CompletionPlan{uploadKey: upload.Key, request: request, fingerprint: fingerprint, Quorum: int(upload.WriteQuorum)}
	if upload.State == "published" {
		var versionID uint64
		var recordedDigest []byte
		if err := tx.QueryRowContext(ctx, `SELECT completed_version_id, completion_digest FROM uploads WHERE id = ?`, upload.id).
			Scan(&versionID, &recordedDigest); err != nil {
			return CompletionPlan{}, fmt.Errorf("read completion fingerprint: %w", err)
		}
		if !bytes.Equal(fingerprint[:], recordedDigest) {
			return CompletionPlan{}, ErrManifest
		}
		version, err := scanVersion(tx.QueryRowContext(ctx, versionSelect+` WHERE v.id = ? AND v.tenant_id = ?`, versionID, upload.tenantID))
		if err != nil {
			return CompletionPlan{}, err
		}
		plan.Published = &version
		return plan, nil
	}
	if err := upload.ensureOpen(); err != nil {
		return CompletionPlan{}, err
	}
	var staging bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM part_stages WHERE upload_id = ? AND part_number <= ?)`, upload.id, len(request.Parts)).Scan(&staging); err != nil {
		return CompletionPlan{}, fmt.Errorf("check pending part stages: %w", err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT p.part_number, p.revision, b.id, b.generation, b.digest, b.bytes
		FROM upload_parts p JOIN blocks b ON b.id = p.block_id WHERE p.upload_id = ? AND p.part_number <= ? ORDER BY p.part_number`, upload.id, len(request.Parts))
	if err != nil {
		return CompletionPlan{}, fmt.Errorf("read uploaded manifest: %w", err)
	}
	defer rows.Close()
	blocks := make([]Block, len(request.Parts))
	revisions := make([]uint64, len(request.Parts))
	for rows.Next() {
		var number int
		var revision uint64
		var digest []byte
		block := Block{Blob: node.Blob{Tenant: upload.tenantID}}
		if err := rows.Scan(&number, &revision, &block.ID, &block.Blob.Generation, &digest, &block.Size); err != nil {
			return CompletionPlan{}, fmt.Errorf("decode manifest block: %w", err)
		}
		copy(block.Blob.Digest[:], digest)
		if request.Parts[number-1].SHA256 != hex.EncodeToString(digest) {
			return CompletionPlan{}, ErrManifest
		}
		blocks[number-1], revisions[number-1] = block, revision
		plan.bytes += block.Size
	}
	if err := rows.Err(); err != nil {
		return CompletionPlan{}, err
	}
	missing := &MissingParts{}
	for i, block := range blocks {
		if block.ID == 0 {
			missing.Numbers = append(missing.Numbers, i+1)
		}
	}
	if len(missing.Numbers) != 0 {
		return CompletionPlan{}, missing
	}
	if staging {
		return CompletionPlan{}, ErrPartConflict
	}
	if upload.PlannedBytes != nil && plan.bytes != *upload.PlannedBytes {
		return CompletionPlan{}, ErrManifest
	}
	plan.Blocks, plan.revisions = blocks, revisions
	return plan, nil
}

type objectHead struct {
	id, tenant, bucket, revision uint64
	current                      *uint64
	live                         bool
	key                          string
}

func findOrCreateHead(ctx context.Context, tx *sql.Tx, tenant, bucket uint64, key string) (objectHead, error) {
	if _, err := tx.ExecContext(ctx, `INSERT INTO object_heads (tenant_id, bucket_id, object_key) VALUES (?, ?, ?)
		ON DUPLICATE KEY UPDATE id = id`, tenant, bucket, key); err != nil {
		return objectHead{}, fmt.Errorf("lock object address: %w", err)
	}
	return loadObjectHead(ctx, tx, tenant, bucket, key)
}

func loadObjectHead(ctx context.Context, tx *sql.Tx, tenant, bucket uint64, key string) (objectHead, error) {
	head := objectHead{tenant: tenant, bucket: bucket, key: key}
	err := tx.QueryRowContext(ctx, `SELECT h.id, h.revision, h.current_version_id, COALESCE(v.kind = 'object', FALSE)
		FROM object_heads h LEFT JOIN object_versions v ON v.id = h.current_version_id
		WHERE h.tenant_id = ? AND h.bucket_id = ? AND h.object_key = ?`, tenant, bucket, key).
		Scan(&head.id, &head.revision, &head.current, &head.live)
	if err != nil {
		return objectHead{}, lookupError("read object address", err)
	}
	return head, nil
}

func checkCondition(head objectHead, expected *uint64) error {
	if expected == nil || (*expected == 0 && !head.live) || (head.current != nil && *expected == *head.current) {
		return nil
	}
	return ErrCondition
}

func insertVersion(ctx context.Context, tx *sql.Tx, head objectHead, kind string, bytes int64, digest []byte) (Version, error) {
	if _, err := tx.ExecContext(ctx, `UPDATE bucket_timelines SET sequence = sequence + 1 WHERE bucket_id = ?`, head.bucket); err != nil {
		return Version{}, fmt.Errorf("advance bucket timeline: %w", err)
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO object_versions (head_id, tenant_id, bucket_id, revision, bucket_sequence, kind, bytes, digest)
		SELECT ?, ?, bucket_id, ?, sequence, ?, ?, ? FROM bucket_timelines WHERE bucket_id = ?`,
		head.id, head.tenant, head.revision+1, kind, bytes, digest, head.bucket)
	if err != nil {
		return Version{}, fmt.Errorf("allocate object version: %w", err)
	}
	versionID, err := result.LastInsertId()
	if err != nil {
		return Version{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE object_heads SET revision = revision + 1, current_version_id = ? WHERE id = ?`, versionID, head.id); err != nil {
		return Version{}, fmt.Errorf("publish object head: %w", err)
	}
	if head.current != nil {
		if _, err := tx.ExecContext(ctx, `UPDATE object_versions v JOIN buckets b ON b.id = v.bucket_id
			SET v.prune_after = TIMESTAMPADD(SECOND, b.version_retention_seconds, UTC_TIMESTAMP(6))
			WHERE v.id = ? AND b.version_retention_seconds IS NOT NULL`, *head.current); err != nil {
			return Version{}, fmt.Errorf("schedule history retention: %w", err)
		}
	}
	return scanVersion(tx.QueryRowContext(ctx, versionSelect+` WHERE v.id = ?`, versionID))
}

const versionSelect = `SELECT v.id, v.bucket_id, h.object_key, v.revision, v.kind, v.bytes, LOWER(HEX(v.digest)), v.created_at, v.pruned_at, v.bucket_sequence
	FROM object_versions v JOIN object_heads h ON h.id = v.head_id`

func scanVersion(row interface{ Scan(...any) error }) (Version, error) {
	var v Version
	err := row.Scan(&v.ID, &v.BucketID, &v.ObjectKey, &v.Revision, &v.Kind, &v.Bytes, &v.SHA256, &v.CreatedAt, &v.PrunedAt, &v.sequence)
	if err != nil {
		return Version{}, lookupError("read object version", err)
	}
	return v, nil
}
