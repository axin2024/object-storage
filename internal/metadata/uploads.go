package metadata

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

var (
	ErrQuota         = errors.New("tenant byte quota exceeded")
	ErrUploadExpired = errors.New("upload session expired")
	ErrUploadClosed  = errors.New("upload session closed")
)

type Upload struct {
	Key           string     `json:"upload_id"`
	BucketID      uint64     `json:"bucket_id"`
	ObjectKey     string     `json:"object_key"`
	State         string     `json:"state"`
	PlannedBytes  *int64     `json:"planned_bytes,omitempty"`
	ReservedBytes int64      `json:"reserved_bytes"`
	UploadedBytes int64      `json:"uploaded_bytes"`
	ExpiresAt     time.Time  `json:"expires_at"`
	FinishedAt    *time.Time `json:"finished_at,omitempty"`
	Replicas      uint8      `json:"replica_count"`
	WriteQuorum   uint8      `json:"write_quorum"`
	Expired       bool       `json:"expired"`
	VersionID     *uint64    `json:"completed_version_id,omitempty"`
	WriteEpoch    uint64     `json:"write_epoch,omitempty"`

	id, tenantID uint64
	stagedDelta  int64
}

const uploadFields = `id, tenant_id, LOWER(HEX(upload_key)), bucket_id, object_key, state,
	planned_bytes, reserved_bytes, active_bytes, expires_at, finished_at, replica_count, write_quorum,
	(expires_at <= UTC_TIMESTAMP(6) AND state IN ('open', 'expired')), staged_delta, completed_version_id, write_epoch`

func (s *Store) BeginUpload(ctx context.Context, principal Principal, bucket, objectKey string, plannedBytes *int64) (Upload, error) {
	if !bucketName.MatchString(bucket) || !validObjectKey(objectKey) ||
		(plannedBytes != nil && *plannedBytes < 0) {
		return Upload{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Upload{}, err
	}
	defer tx.Rollback()
	var id uint64
	var p BucketPolicy
	if err := tx.QueryRowContext(ctx, `SELECT id, replica_count, write_quorum, upload_ttl_seconds FROM buckets
		WHERE tenant_id = ? AND name = ? AND (? = 0 OR id = ?)`, principal.tenant, bucket, principal.bucket, principal.bucket).
		Scan(&id, &p.Replicas, &p.WriteQuorum, &p.UploadTTL); err != nil {
		return Upload{}, lookupError("find upload bucket", err)
	}
	if err := authorizeWrite(ctx, tx, principal, id, Write); err != nil {
		return Upload{}, err
	}
	if err := lockTenant(ctx, tx, principal.tenant); err != nil {
		return Upload{}, err
	}
	epoch, err := guardBucketWriter(ctx, tx, id, requestWriteEpoch(ctx), false)
	if err != nil {
		return Upload{}, err
	}
	var reservation int64
	if plannedBytes != nil {
		reservation = *plannedBytes
	}
	if err := reserve(ctx, tx, principal.tenant, reservation); err != nil {
		return Upload{}, err
	}
	var key [16]byte
	rand.Read(key[:])
	result, err := tx.ExecContext(ctx, `INSERT INTO uploads (upload_key, tenant_id, bucket_id, object_key,
		planned_bytes, reserved_bytes, replica_count, write_quorum, expires_at, write_epoch)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), ?)`,
		key[:], principal.tenant, id, objectKey, plannedBytes, reservation, p.Replicas, p.WriteQuorum, p.UploadTTL, epoch)
	if err != nil {
		return Upload{}, fmt.Errorf("open upload session: %w", err)
	}
	rowID, err := result.LastInsertId()
	if err != nil {
		return Upload{}, err
	}
	upload, err := scanUpload(tx.QueryRowContext(ctx, `SELECT `+uploadFields+` FROM uploads WHERE id = ?`, rowID))
	if err != nil {
		return Upload{}, err
	}
	if err := writeAudit(ctx, tx, principal.tenant, &principal.credential, "upload_opened", upload.id, map[string]string{"upload_id": upload.Key}); err != nil {
		return Upload{}, err
	}
	return upload, tx.Commit()
}

func (s *Store) GetUpload(ctx context.Context, principal Principal, key string) (Upload, error) {
	if principal.tenant == 0 || principal.credential == 0 {
		return Upload{}, ErrForbidden
	}
	id, err := decodeUploadKey(key)
	if err != nil {
		return Upload{}, err
	}
	return scanUpload(s.db.QueryRowContext(ctx, `SELECT `+uploadFields+` FROM uploads
		WHERE upload_key = ? AND tenant_id = ? AND (? = 0 OR bucket_id = ?) AND EXISTS
		(SELECT 1 FROM credentials WHERE id = ? AND tenant_id = uploads.tenant_id AND revoked_at IS NULL AND expires_at > UTC_TIMESTAMP(6))`,
		id, principal.tenant, principal.bucket, principal.bucket, principal.credential))
}

type UploadPage struct {
	Items      []Upload `json:"items"`
	NextBefore uint64   `json:"next_before,omitempty"`
}

func (s *Store) ListUploads(ctx context.Context, principal Principal, bucket, state string, before uint64, limit int) (UploadPage, error) {
	if limit < 1 || limit > 1000 {
		return UploadPage{}, ErrInvalid
	}
	switch state {
	case "", "open", "published", "aborted", "expired":
	default:
		return UploadPage{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return UploadPage{}, err
	}
	defer tx.Rollback()
	bucketID, _, err := scopedBucket(ctx, tx, principal, bucket)
	if err != nil {
		return UploadPage{}, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT `+uploadFields+` FROM uploads WHERE tenant_id = ? AND bucket_id = ?
		AND (? = '' OR state = ?) AND (? = 0 OR id < ?) ORDER BY id DESC LIMIT ?`, principal.tenant, bucketID, state, state, before, before, limit+1)
	if err != nil {
		return UploadPage{}, fmt.Errorf("list bucket uploads: %w", err)
	}
	defer rows.Close()
	page := UploadPage{Items: make([]Upload, 0, limit)}
	for rows.Next() {
		upload, err := scanUpload(rows)
		if err != nil {
			return UploadPage{}, err
		}
		if len(page.Items) == limit {
			page.NextBefore = page.Items[len(page.Items)-1].id
			break
		}
		page.Items = append(page.Items, upload)
	}
	if err := rows.Err(); err != nil {
		return UploadPage{}, err
	}
	if err := rows.Close(); err != nil {
		return UploadPage{}, err
	}
	return page, tx.Commit()
}

func (s *Store) AbortUpload(ctx context.Context, principal Principal, key string) (Upload, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Upload{}, err
	}
	defer tx.Rollback()
	upload, err := lockUpload(ctx, tx, principal, key)
	if err != nil {
		return Upload{}, err
	}
	switch upload.State {
	case "aborted", "expired":
		return upload, nil
	case "published":
		return Upload{}, ErrUploadClosed
	}
	state := "aborted"
	if upload.Expired {
		state = "expired"
	}
	upload, err = closeUpload(ctx, tx, upload, state, &principal.credential)
	if err != nil {
		return Upload{}, err
	}
	return upload, tx.Commit()
}

// ExpireUpload settles one session at a time, so a large expiry backlog cannot
// hold the tenant quota lock while unrelated tenants wait to start uploads.
func (s *Store) ExpireUpload(ctx context.Context) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	upload, err := scanUpload(tx.QueryRowContext(ctx, `SELECT `+uploadFields+` FROM uploads
		WHERE state = 'open' AND expires_at <= UTC_TIMESTAMP(6) ORDER BY expires_at, id LIMIT 1 FOR UPDATE SKIP LOCKED`))
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err := closeUpload(ctx, tx, upload, "expired", nil); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func lockUpload(ctx context.Context, tx *sql.Tx, principal Principal, key string) (Upload, error) {
	if principal.permission != Write && principal.permission != Admin {
		return Upload{}, ErrForbidden
	}
	id, err := decodeUploadKey(key)
	if err != nil {
		return Upload{}, err
	}
	var bucket uint64
	if err := tx.QueryRowContext(ctx, `SELECT bucket_id FROM uploads WHERE upload_key = ? AND tenant_id = ? AND (? = 0 OR bucket_id = ?)`,
		id, principal.tenant, principal.bucket, principal.bucket).Scan(&bucket); err != nil {
		return Upload{}, lookupError("find upload scope", err)
	}
	if err := authorizeWrite(ctx, tx, principal, bucket, Write); err != nil {
		return Upload{}, err
	}
	return scanUpload(tx.QueryRowContext(ctx, `SELECT `+uploadFields+` FROM uploads WHERE upload_key = ? AND tenant_id = ? FOR UPDATE`, id, principal.tenant))
}

func scanUpload(row interface{ Scan(...any) error }) (Upload, error) {
	var u Upload
	err := row.Scan(&u.id, &u.tenantID, &u.Key, &u.BucketID, &u.ObjectKey, &u.State,
		&u.PlannedBytes, &u.ReservedBytes, &u.UploadedBytes, &u.ExpiresAt, &u.FinishedAt, &u.Replicas, &u.WriteQuorum, &u.Expired,
		&u.stagedDelta, &u.VersionID, &u.WriteEpoch)
	if err != nil {
		return Upload{}, lookupError("read upload", err)
	}
	return u, nil
}

func decodeUploadKey(key string) ([]byte, error) {
	if len(key) != 32 {
		return nil, ErrInvalid
	}
	decoded, err := hex.DecodeString(key)
	if err != nil {
		return nil, ErrInvalid
	}
	return decoded, nil
}

func reserve(ctx context.Context, tx *sql.Tx, tenant uint64, bytes int64) error {
	if bytes == 0 {
		return nil
	}
	result, err := tx.ExecContext(ctx, `UPDATE tenants SET reserved_bytes = reserved_bytes + ? WHERE id = ?
		AND quota_bytes - retained_bytes - reserved_bytes >= ?`, bytes, tenant, bytes)
	if err != nil {
		return fmt.Errorf("reserve tenant quota: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrQuota
	}
	return nil
}

func release(ctx context.Context, tx *sql.Tx, tenant uint64, bytes int64) error {
	if bytes == 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tenants SET reserved_bytes = reserved_bytes - ? WHERE id = ?`, bytes, tenant); err != nil {
		return fmt.Errorf("release tenant reservation: %w", err)
	}
	return nil
}

func closeUpload(ctx context.Context, tx *sql.Tx, upload Upload, state string, actor *uint64) (Upload, error) {
	if err := lockTenant(ctx, tx, upload.tenantID); err != nil {
		return Upload{}, err
	}
	if err := detachUploadBlocks(ctx, tx, upload.id); err != nil {
		return Upload{}, err
	}
	if err := release(ctx, tx, upload.tenantID, upload.ReservedBytes); err != nil {
		return Upload{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE uploads SET state = ?, finished_at = UTC_TIMESTAMP(6), reserved_bytes = 0,
		active_bytes = 0, staged_delta = 0 WHERE id = ?`, state, upload.id); err != nil {
		return Upload{}, fmt.Errorf("close upload: %w", err)
	}
	if err := writeAudit(ctx, tx, upload.tenantID, actor, "upload_"+state, upload.id, map[string]string{"upload_id": upload.Key}); err != nil {
		return Upload{}, err
	}
	return scanUpload(tx.QueryRowContext(ctx, `SELECT `+uploadFields+` FROM uploads WHERE id = ?`, upload.id))
}

func detachUploadBlocks(ctx context.Context, tx *sql.Tx, uploadID uint64) error {
	for _, table := range []string{"upload_parts", "part_stages"} {
		if _, err := tx.ExecContext(ctx, `UPDATE blocks b JOIN `+table+` p ON p.block_id = b.id
			SET b.last_reference_at = UTC_TIMESTAMP(6) WHERE p.upload_id = ?`, uploadID); err != nil {
			return fmt.Errorf("record dropped upload references: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE upload_id = ?`, uploadID); err != nil {
			return fmt.Errorf("detach upload blocks: %w", err)
		}
	}
	return nil
}
