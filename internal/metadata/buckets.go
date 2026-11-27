package metadata

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

type BucketPolicy struct {
	Replicas         uint8   `json:"replica_count"`
	WriteQuorum      uint8   `json:"write_quorum"`
	UploadTTL        uint32  `json:"upload_ttl_seconds"`
	VersionRetention *uint32 `json:"version_retention_seconds,omitempty"`
}

func (p BucketPolicy) valid() bool {
	return p.Replicas >= 1 && p.Replicas <= 9 && p.WriteQuorum >= 1 && p.WriteQuorum <= p.Replicas &&
		p.UploadTTL >= 60 && p.UploadTTL <= 604800 && (p.VersionRetention == nil || *p.VersionRetention >= 3600)
}

type Bucket struct {
	ID         uint64       `json:"id"`
	TenantID   uint64       `json:"tenant_id"`
	Name       string       `json:"name"`
	Writable   bool         `json:"can_write"`
	Managed    bool         `json:"can_admin"`
	WriteEpoch uint64       `json:"write_epoch,omitempty"`
	CreatedAt  time.Time    `json:"created_at"`
	Policy     BucketPolicy `json:"policy"`
}

func (s *Store) CreateBucket(ctx context.Context, principal Principal, name string, policy BucketPolicy) (Bucket, error) {
	if !bucketName.MatchString(name) || !policy.valid() {
		return Bucket{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Bucket{}, err
	}
	defer tx.Rollback()
	if err := authorizeWrite(ctx, tx, principal, 0, Admin); err != nil {
		return Bucket{}, err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO buckets (tenant_id, name, replica_count, write_quorum, upload_ttl_seconds, version_retention_seconds)
		VALUES (?, ?, ?, ?, ?, ?)`, principal.tenant, name, policy.Replicas, policy.WriteQuorum, policy.UploadTTL, policy.VersionRetention)
	if err != nil {
		return Bucket{}, insertError("create bucket", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return Bucket{}, err
	}
	bucket := Bucket{ID: uint64(id), TenantID: principal.tenant, Name: name, Policy: policy, Writable: true, Managed: true}
	if _, err := tx.ExecContext(ctx, `INSERT INTO bucket_timelines (bucket_id) VALUES (?)`, bucket.ID); err != nil {
		return Bucket{}, fmt.Errorf("initialize bucket timeline: %w", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT created_at FROM buckets WHERE id = ?`, bucket.ID).Scan(&bucket.CreatedAt); err != nil {
		return Bucket{}, err
	}
	if err := writeAudit(ctx, tx, bucket.TenantID, &principal.credential, "bucket_created", bucket.ID, policy); err != nil {
		return Bucket{}, err
	}
	return bucket, tx.Commit()
}

func (s *Store) ListBuckets(ctx context.Context, principal Principal, after string, limit int) ([]Bucket, error) {
	if principal.tenant == 0 || principal.credential == 0 {
		return nil, ErrForbidden
	}
	if limit < 1 || limit > 1000 || (after != "" && !bucketName.MatchString(after)) {
		return nil, ErrInvalid
	}
	rows, err := s.db.QueryContext(ctx, `SELECT b.id, b.tenant_id, b.name, b.created_at, b.replica_count,
		b.write_quorum, b.upload_ttl_seconds, b.version_retention_seconds, COALESCE(r.write_epoch,0), COALESCE(r.role,'primary')
		FROM buckets b JOIN credentials c ON c.tenant_id = b.tenant_id AND (c.bucket_id IS NULL OR c.bucket_id = b.id)
		LEFT JOIN storage_replication_rules r ON r.bucket_id=b.id
		WHERE b.tenant_id = ? AND c.id = ? AND c.revoked_at IS NULL AND c.expires_at > UTC_TIMESTAMP(6)
		AND b.name > ? ORDER BY b.name LIMIT ?`, principal.tenant, principal.credential, after, limit)
	if err != nil {
		return nil, fmt.Errorf("list tenant buckets: %w", err)
	}
	defer rows.Close()
	items := make([]Bucket, 0)
	for rows.Next() {
		var b Bucket
		var role string
		if err := rows.Scan(&b.ID, &b.TenantID, &b.Name, &b.CreatedAt, &b.Policy.Replicas, &b.Policy.WriteQuorum,
			&b.Policy.UploadTTL, &b.Policy.VersionRetention, &b.WriteEpoch, &role); err != nil {
			return nil, fmt.Errorf("decode bucket: %w", err)
		}
		b.Writable = role == "primary" && principal.CanWrite(b.ID)
		b.Managed = principal.CanAdmin(b.ID)
		items = append(items, b)
	}
	return items, rows.Err()
}
