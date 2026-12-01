package metadata

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// Source and destination are always resolved inside the authenticated bucket.
type RecoveryFilter struct {
	Source    string    `json:"source_prefix"`
	Target    string    `json:"target_prefix"`
	AsOf      time.Time `json:"as_of"`
	Collision string    `json:"collision_policy"`
	VersionID uint64    `json:"version_id,omitempty"`
}

type RecoveryItem struct {
	SourceID  uint64 `json:"source_version"`
	Key       string `json:"source_key"`
	Target    string `json:"target_key"`
	Bytes     int64  `json:"bytes"`
	Collision bool   `json:"collision_at_preview"`
	Status    string `json:"status"`
	TargetID  uint64 `json:"target_version,omitempty"`
	Digest    string `json:"verified_sha256,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

type PrefixRecovery struct {
	ID       uint64         `json:"id,omitempty"`
	Approved bool           `json:"approved"`
	Bucket   string         `json:"bucket"`
	Filter   RecoveryFilter `json:"selection"`
	Bytes    int64          `json:"total_bytes"`
	Items    []RecoveryItem `json:"items"`
}

func recoverySelection(ctx context.Context, tx *sql.Tx, p Principal, bucket uint64, filter RecoveryFilter) ([]RecoveryItem, error) {
	if !validObjectKey(filter.Source) || !validObjectKey(filter.Target) || !strings.HasSuffix(filter.Source, "/") || !strings.HasSuffix(filter.Target, "/") ||
		strings.HasPrefix(filter.Target, filter.Source) || strings.HasPrefix(filter.Source, filter.Target) || filter.AsOf.IsZero() || filter.AsOf.After(time.Now()) ||
		(filter.Collision != "skip" && filter.Collision != "fail") {
		return nil, ErrInvalid
	}
	args := []any{filter.AsOf.UTC(), p.tenant, bucket, []byte(filter.Source)}
	query := `SELECT v.id,h.object_key,v.bytes FROM object_heads h JOIN object_versions v ON v.id=(SELECT x.id FROM object_versions x
		WHERE x.head_id=h.id AND x.created_at<=? ORDER BY x.revision DESC LIMIT 1)
		WHERE h.tenant_id=? AND h.bucket_id=? AND h.object_key>=? AND v.kind='object' AND v.pruned_at IS NULL AND v.quarantined_at IS NULL`
	if upper := prefixCeiling(filter.Source); upper != nil {
		query += " AND h.object_key<?"
		args = append(args, upper)
	}
	if filter.VersionID != 0 {
		// An explicit historical version is allowed even if a later version already existed at the cutoff.
		query = `SELECT v.id,h.object_key,v.bytes FROM object_versions v JOIN object_heads h ON v.head_id=h.id WHERE v.created_at<=?
			AND h.tenant_id=? AND h.bucket_id=? AND h.object_key>=? AND v.kind='object' AND v.pruned_at IS NULL AND v.quarantined_at IS NULL AND v.id=?`
		args = []any{filter.AsOf.UTC(), p.tenant, bucket, []byte(filter.Source), filter.VersionID}
		if upper := prefixCeiling(filter.Source); upper != nil {
			query += " AND h.object_key<?"
			args = append(args, upper)
		}
	}
	rows, err := tx.QueryContext(ctx, query+" ORDER BY h.object_key LIMIT 1001", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []RecoveryItem{}
	for rows.Next() {
		var item RecoveryItem
		if err := rows.Scan(&item.SourceID, &item.Key, &item.Bytes); err != nil {
			return nil, err
		}
		item.Target = filter.Target + strings.TrimPrefix(item.Key, filter.Source)
		item.Status = "pending"
		if !validObjectKey(item.Target) || len(items) == 1000 {
			return nil, ErrInvalid
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if filter.VersionID != 0 && len(items) == 0 {
		return nil, ErrNotFound
	}
	for i := range items {
		err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM object_heads h JOIN object_versions v ON h.current_version_id=v.id
			WHERE h.bucket_id=? AND h.object_key=? AND v.kind='object')`, bucket, items[i].Target).Scan(&items[i].Collision)
		if err != nil {
			return nil, err
		}
	}
	return items, nil
}

// An empty request key previews the catalog. A nonempty key freezes its source versions durably.
func (s *Store) PlanPrefixRecovery(ctx context.Context, p Principal, bucket, key string, filter RecoveryFilter) (PrefixRecovery, error) {
	result := PrefixRecovery{Bucket: bucket, Filter: filter}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	id, _, err := scopedBucket(ctx, tx, p, bucket)
	if err != nil {
		return result, err
	}
	var epoch uint64
	if key != "" {
		if !slug.MatchString(key) {
			return result, ErrInvalid
		}
		if err = authorizeWrite(ctx, tx, p, id, Write); err != nil {
			return result, err
		}
		epoch, err = guardBucketWriter(ctx, tx, id, requestWriteEpoch(ctx), false)
		if err != nil {
			return result, err
		}
		var spec []byte
		err = tx.QueryRowContext(ctx, "SELECT id,spec FROM prefix_recoveries WHERE bucket_id=? AND request_key=? FOR UPDATE", id, key).Scan(&result.ID, &spec)
		if err == nil {
			var previous RecoveryFilter
			if err = json.Unmarshal(spec, &previous); err != nil {
				return result, err
			}
			previous.AsOf = previous.AsOf.UTC()
			filter.AsOf = filter.AsOf.UTC()
			if previous != filter {
				return result, ErrConflict
			}
			if err = tx.Commit(); err != nil {
				return result, err
			}
			return s.PrefixRecovery(ctx, p, bucket, result.ID)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return result, err
		}
	}
	result.Items, err = recoverySelection(ctx, tx, p, id, filter)
	if err != nil {
		return result, err
	}
	for _, item := range result.Items {
		result.Bytes += item.Bytes
	}
	if key != "" {
		spec, err := json.Marshal(filter)
		if err != nil {
			return result, err
		}
		r, err := tx.ExecContext(ctx, "INSERT INTO prefix_recoveries(tenant_id,bucket_id,requested_by,request_key,write_epoch,spec) VALUES(?,?,?,?,?,?)", p.tenant, id, p.credential, key, epoch, spec)
		if err != nil {
			return result, err
		}
		job, err := r.LastInsertId()
		if err != nil {
			return result, err
		}
		result.ID = uint64(job)
		for _, item := range result.Items {
			_, err = tx.ExecContext(ctx, "INSERT INTO prefix_recovery_items(job_id,tenant_id,bucket_id,source_id,target_key,collision_at_preview) VALUES(?,?,?,?,?,?)", result.ID, p.tenant, id, item.SourceID, item.Target, item.Collision)
			if err != nil {
				return result, err
			}
		}
		if err = writeAudit(ctx, tx, p.tenant, &p.credential, "prefix_recovery.request", result.ID, filter); err != nil {
			return result, err
		}
	}
	return result, tx.Commit()
}

func (s *Store) PrefixRecovery(ctx context.Context, p Principal, bucket string, job uint64) (PrefixRecovery, error) {
	result := PrefixRecovery{Bucket: bucket, Items: []RecoveryItem{}}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	id, _, err := scopedBucket(ctx, tx, p, bucket)
	if err != nil {
		return result, err
	}
	var spec []byte
	err = tx.QueryRowContext(ctx, "SELECT id,approved_by IS NOT NULL,spec FROM prefix_recoveries WHERE id=? AND bucket_id=? AND tenant_id=?", job, id, p.tenant).Scan(&result.ID, &result.Approved, &spec)
	if err != nil {
		return result, lookupError("read prefix recovery", err)
	}
	if err = json.Unmarshal(spec, &result.Filter); err != nil {
		return result, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT i.source_id,h.object_key,i.target_key,v.bytes,i.collision_at_preview,i.status,COALESCE(i.target_id,0),COALESCE(LOWER(HEX(i.verified_digest)),'')
		FROM prefix_recovery_items i JOIN object_versions v ON v.id=i.source_id JOIN object_heads h ON h.id=v.head_id WHERE i.job_id=? ORDER BY h.object_key`, job)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var item RecoveryItem
		if err = rows.Scan(&item.SourceID, &item.Key, &item.Target, &item.Bytes, &item.Collision, &item.Status, &item.TargetID, &item.Digest); err != nil {
			return result, err
		}
		if item.Status == "skipped" {
			item.Reason = "target_exists"
		}
		result.Items = append(result.Items, item)
		result.Bytes += item.Bytes
	}
	if err = rows.Err(); err != nil {
		return result, err
	}
	return result, tx.Commit()
}

func (s *Store) ApprovePrefixRecovery(ctx context.Context, p Principal, bucket string, job uint64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	id, _, err := scopedBucket(ctx, tx, p, bucket)
	if err != nil {
		return err
	}
	if err = authorizeWrite(ctx, tx, p, id, Admin); err != nil {
		return err
	}
	var epoch uint64
	err = tx.QueryRowContext(ctx, "SELECT write_epoch FROM prefix_recoveries WHERE id=? AND bucket_id=? AND tenant_id=?", job, id, p.tenant).Scan(&epoch)
	if err != nil {
		return lookupError("read recovery epoch", err)
	}
	if _, err = guardBucketWriter(ctx, tx, id, epoch, false); err != nil {
		return err
	}
	r, err := tx.ExecContext(ctx, "UPDATE prefix_recoveries SET approved_by=? WHERE id=? AND approved_by IS NULL", p.credential, job)
	if err != nil {
		return err
	}
	count, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if count == 1 {
		if err = writeAudit(ctx, tx, p.tenant, &p.credential, "prefix_recovery.approve", job, nil); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// CommitRecoveredVersion publishes a new manifest in the same transaction as its receipt.
// The controller has read all source bytes and compared their whole-object SHA-256.
func (s *Store) CommitRecoveredVersion(ctx context.Context, p Principal, bucket string, job, source uint64, digest [32]byte) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	id, _, err := scopedBucket(ctx, tx, p, bucket)
	if err != nil {
		return err
	}
	if err = authorizeWrite(ctx, tx, p, id, Write); err != nil {
		return err
	}
	if err = lockTenant(ctx, tx, p.tenant); err != nil {
		return err
	}
	var epoch uint64
	var approved bool
	var policy string
	err = tx.QueryRowContext(ctx, `SELECT write_epoch,approved_by IS NOT NULL,JSON_UNQUOTE(JSON_EXTRACT(spec,'$.collision_policy'))
	FROM prefix_recoveries WHERE id=? AND bucket_id=? AND tenant_id=?`, job, id, p.tenant).Scan(&epoch, &approved, &policy)
	if err != nil {
		return lookupError("read approved recovery", err)
	}
	if !approved {
		return ErrForbidden
	}
	if _, err = guardBucketWriter(ctx, tx, id, epoch, false); err != nil {
		return err
	}
	var key, status, expected string
	var size int64
	var unavailable bool
	err = tx.QueryRowContext(ctx, `SELECT i.target_key,i.status,v.bytes,LOWER(HEX(v.digest)),v.pruned_at IS NOT NULL OR v.quarantined_at IS NOT NULL
	FROM prefix_recovery_items i JOIN object_versions v ON v.id=i.source_id WHERE i.job_id=? AND i.source_id=? FOR UPDATE`, job, source).Scan(&key, &status, &size, &expected, &unavailable)
	if err != nil {
		return lookupError("read recovery item", err)
	}
	if status != "pending" {
		return nil
	}
	if unavailable {
		return ErrVersionPruned
	}
	if expected != hex.EncodeToString(digest[:]) {
		return ErrManifest
	}
	head, err := findOrCreateHead(ctx, tx, p.tenant, id, key)
	if err != nil {
		return err
	}
	if head.live {
		if policy != "skip" {
			return ErrCondition
		}
		_, err = tx.ExecContext(ctx, "UPDATE prefix_recovery_items SET status='skipped' WHERE job_id=? AND source_id=?", job, source)
		if err != nil {
			return err
		}
		return tx.Commit()
	}
	if size > 0 {
		r, err := tx.ExecContext(ctx, "UPDATE tenants SET retained_bytes=retained_bytes+? WHERE id=? AND quota_bytes-retained_bytes-reserved_bytes>=?", size, p.tenant, size)
		if err != nil {
			return err
		}
		count, err := r.RowsAffected()
		if err != nil {
			return err
		}
		if count != 1 {
			return ErrQuota
		}
	}
	v, err := insertVersion(ctx, tx, head, "object", size, digest[:])
	if err != nil {
		return err
	}
	for _, query := range []string{
		"INSERT INTO manifest_parts(version_id,tenant_id,part_number,block_id,byte_offset) SELECT ?,tenant_id,part_number,block_id,byte_offset FROM manifest_parts WHERE version_id=?",
		"INSERT INTO archive_protections(version_id,tenant_id,bucket_id,retain_until,frozen_at,freeze_reason) SELECT ?,tenant_id,bucket_id,retain_until,frozen_at,freeze_reason FROM archive_protections WHERE version_id=?",
		"INSERT INTO storage_version_tags(version_id,tags) SELECT ?,tags FROM storage_version_tags WHERE version_id=?",
		"INSERT INTO physical_version_pools(version_id,pool_id,revision) SELECT ?,pool_id,1 FROM physical_version_pools WHERE version_id=?",
	} {
		if _, err = tx.ExecContext(ctx, query, v.ID, source); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE prefix_recovery_items SET status='restored',target_id=?,verified_digest=? WHERE job_id=? AND source_id=?", v.ID, digest[:], job, source)
	if err != nil {
		return err
	}
	if err = writeAudit(ctx, tx, p.tenant, &p.credential, "prefix_recovery.restore", v.ID, map[string]uint64{"source": source, "job": job}); err != nil {
		return err
	}
	return tx.Commit()
}
