package metadata

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"
)

var ErrArchiveUnavailable = errors.New("object version is no longer available for archive protection")

type ArchiveProtection struct {
	ID          uint64     `json:"lock_id"`
	Version     uint64     `json:"version_id"`
	Revision    uint64     `json:"revision"`
	RetainUntil *time.Time `json:"retain_until,omitempty"`
	FrozenAt    *time.Time `json:"frozen_at,omitempty"`
	Reason      *string    `json:"freeze_reason,omitempty"`
}

type ArchiveUpdate struct {
	ExpectedRevision uint64     `json:"expected_revision"`
	RetainUntil      *time.Time `json:"retain_until,omitempty"`
	FreezeReason     string     `json:"freeze_reason,omitempty"`
}

type ArchiveRelease struct {
	ID           uint64     `json:"release_receipt"`
	Lock         uint64     `json:"lock_id"`
	LockRevision uint64     `json:"lock_revision"`
	RequestKey   string     `json:"request_key"`
	Reason       string     `json:"reason"`
	RequestedBy  uint64     `json:"requested_by"`
	RequestedAt  time.Time  `json:"requested_at"`
	ApprovedBy   *uint64    `json:"approved_by,omitempty"`
	ApprovedAt   *time.Time `json:"approved_at,omitempty"`
	ApprovalKey  *string    `json:"approval_key,omitempty"`
}

const archiveSelect = `SELECT id,version_id,revision,retain_until,frozen_at,freeze_reason
	FROM archive_protections WHERE tenant_id=? AND bucket_id=? AND version_id=?`

const archiveReleaseSelect = `SELECT id,lock_id,lock_revision,request_key,reason,requested_by,requested_at,
	approved_by,approved_at,approval_key FROM archive_release_requests WHERE tenant_id=? AND lock_id=?`

func readArchive(row *sql.Row) (ArchiveProtection, error) {
	var lock ArchiveProtection
	if err := row.Scan(&lock.ID, &lock.Version, &lock.Revision, &lock.RetainUntil, &lock.FrozenAt, &lock.Reason); err != nil {
		return lock, lookupError("read archive protection", err)
	}
	return lock, nil
}

func readArchiveRelease(row interface{ Scan(...any) error }) (ArchiveRelease, error) {
	var release ArchiveRelease
	if err := row.Scan(&release.ID, &release.Lock, &release.LockRevision, &release.RequestKey, &release.Reason, &release.RequestedBy,
		&release.RequestedAt, &release.ApprovedBy, &release.ApprovedAt, &release.ApprovalKey); err != nil {
		return release, lookupError("read archive release", err)
	}
	return release, nil
}

func lockArchiveVersion(ctx context.Context, tx *sql.Tx, principal Principal, bucketName string, version uint64, allowPruned bool) (uint64, time.Time, error) {
	bucket, _, err := scopedBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return 0, time.Time{}, err
	}
	if err := authorizeWrite(ctx, tx, principal, bucket, Admin); err != nil {
		return 0, time.Time{}, err
	}
	if err := lockTenant(ctx, tx, principal.tenant); err != nil {
		return 0, time.Time{}, err
	}
	var pruned *time.Time
	var now time.Time
	err = tx.QueryRowContext(ctx, `SELECT pruned_at,UTC_TIMESTAMP(6) FROM object_versions
		WHERE tenant_id=? AND bucket_id=? AND id=? AND quarantined_at IS NULL FOR UPDATE`, principal.tenant, bucket, version).Scan(&pruned, &now)
	if err != nil {
		return 0, time.Time{}, lookupError("lock object version for protection", err)
	}
	if pruned != nil && !allowPruned {
		return 0, time.Time{}, ErrArchiveUnavailable
	}
	return bucket, now, nil
}

func (s *Store) ArchiveReleaseHistory(ctx context.Context, principal Principal, bucketName string, version, before uint64, limit int) ([]ArchiveRelease, error) {
	if limit < 1 || limit > 100 {
		return nil, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return nil, err
	}
	lock, err := readArchive(tx.QueryRowContext(ctx, archiveSelect, principal.tenant, bucket, version))
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, archiveReleaseSelect+" AND (?=0 OR id<?) ORDER BY id DESC LIMIT ?",
		principal.tenant, lock.ID, before, before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ArchiveRelease, 0, limit)
	for rows.Next() {
		item, err := readArchiveRelease(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *Store) ArchiveProtection(ctx context.Context, principal Principal, bucketName string, version uint64) (ArchiveProtection, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return ArchiveProtection{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return ArchiveProtection{}, err
	}
	return readArchive(tx.QueryRowContext(ctx, archiveSelect, principal.tenant, bucket, version))
}

func (s *Store) SetArchiveProtection(ctx context.Context, principal Principal, bucketName string, version uint64, change ArchiveUpdate) (ArchiveProtection, error) {
	reason := strings.TrimSpace(change.FreezeReason)
	if (change.RetainUntil == nil && reason == "") || utf8.RuneCountInString(reason) > 240 {
		return ArchiveProtection{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ArchiveProtection{}, err
	}
	defer tx.Rollback()
	bucket, now, err := lockArchiveVersion(ctx, tx, principal, bucketName, version, false)
	if err != nil {
		return ArchiveProtection{}, err
	}
	lock, err := readArchive(tx.QueryRowContext(ctx, archiveSelect, principal.tenant, bucket, version))
	if err != nil && !errors.Is(err, ErrNotFound) {
		return ArchiveProtection{}, err
	}
	if change.ExpectedRevision != lock.Revision {
		return ArchiveProtection{}, ErrConflict
	}
	if change.RetainUntil != nil {
		until := change.RetainUntil.UTC().Truncate(time.Microsecond)
		if !until.After(now) || until.Year() > 9999 {
			return ArchiveProtection{}, ErrInvalid
		}
		if lock.RetainUntil != nil && until.Before(*lock.RetainUntil) {
			return ArchiveProtection{}, ErrConflict
		}
		lock.RetainUntil = &until
	}
	if reason != "" {
		if lock.FrozenAt != nil {
			return ArchiveProtection{}, ErrConflict
		}
		lock.FrozenAt, lock.Reason = &now, &reason
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO archive_protections (tenant_id,bucket_id,version_id,retain_until,frozen_at,freeze_reason)
		VALUES (?,?,?,?,?,?) ON DUPLICATE KEY UPDATE revision=revision+1,retain_until=?,frozen_at=?,freeze_reason=?`,
		principal.tenant, bucket, version, lock.RetainUntil, lock.FrozenAt, lock.Reason, lock.RetainUntil, lock.FrozenAt, lock.Reason)
	if err != nil {
		return ArchiveProtection{}, err
	}
	lock, err = readArchive(tx.QueryRowContext(ctx, archiveSelect, principal.tenant, bucket, version))
	if err != nil {
		return ArchiveProtection{}, err
	}
	if err := writeAudit(ctx, tx, principal.tenant, &principal.credential, "archive_protected", lock.ID, lock); err != nil {
		return ArchiveProtection{}, err
	}
	return lock, tx.Commit()
}

func (s *Store) RequestArchiveRelease(ctx context.Context, principal Principal, bucketName string, version, revision uint64, key, reason string) (ArchiveRelease, error) {
	reason = strings.TrimSpace(reason)
	if !slug.MatchString(key) || reason == "" || utf8.RuneCountInString(reason) > 240 {
		return ArchiveRelease{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ArchiveRelease{}, err
	}
	defer tx.Rollback()
	bucket, _, err := lockArchiveVersion(ctx, tx, principal, bucketName, version, true)
	if err != nil {
		return ArchiveRelease{}, err
	}
	lock, err := readArchive(tx.QueryRowContext(ctx, archiveSelect, principal.tenant, bucket, version))
	if err != nil {
		return ArchiveRelease{}, err
	}
	query := archiveReleaseSelect + " AND request_key=?"
	prior, err := readArchiveRelease(tx.QueryRowContext(ctx, query, principal.tenant, lock.ID, key))
	if err == nil {
		if prior.RequestedBy != principal.credential || prior.Reason != reason || prior.LockRevision != revision {
			return ArchiveRelease{}, ErrConflict
		}
		return prior, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return ArchiveRelease{}, err
	}
	if lock.FrozenAt == nil || lock.Revision != revision {
		return ArchiveRelease{}, ErrConflict
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO archive_release_requests
		(lock_id,tenant_id,lock_revision,request_key,reason,requested_by) VALUES (?,?,?,?,?,?)`,
		lock.ID, principal.tenant, revision, key, reason, principal.credential); err != nil {
		return ArchiveRelease{}, err
	}
	receipt, err := readArchiveRelease(tx.QueryRowContext(ctx, query, principal.tenant, lock.ID, key))
	if err != nil {
		return ArchiveRelease{}, err
	}
	if err := writeAudit(ctx, tx, principal.tenant, &principal.credential, "archive_release_requested", receipt.ID, receipt); err != nil {
		return ArchiveRelease{}, err
	}
	return receipt, tx.Commit()
}

func (s *Store) ApproveArchiveRelease(ctx context.Context, principal Principal, bucketName string, version, releaseID uint64, key string) (ArchiveRelease, error) {
	if !slug.MatchString(key) || releaseID == 0 {
		return ArchiveRelease{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ArchiveRelease{}, err
	}
	defer tx.Rollback()
	bucket, now, err := lockArchiveVersion(ctx, tx, principal, bucketName, version, true)
	if err != nil {
		return ArchiveRelease{}, err
	}
	lock, err := readArchive(tx.QueryRowContext(ctx, archiveSelect, principal.tenant, bucket, version))
	if err != nil {
		return ArchiveRelease{}, err
	}
	query := archiveReleaseSelect + " AND id=?"
	release, err := readArchiveRelease(tx.QueryRowContext(ctx, query, principal.tenant, lock.ID, releaseID))
	if err != nil {
		return ArchiveRelease{}, err
	}
	if release.RequestedBy == principal.credential {
		return ArchiveRelease{}, ErrForbidden
	}
	if release.ApprovedAt != nil {
		if *release.ApprovalKey == key && *release.ApprovedBy == principal.credential {
			return release, nil
		}
		return ArchiveRelease{}, ErrConflict
	}
	if lock.FrozenAt == nil || lock.Revision != release.LockRevision {
		return ArchiveRelease{}, ErrConflict
	}
	if _, err := tx.ExecContext(ctx, `UPDATE archive_release_requests SET approved_by=?,approved_at=?,approval_key=? WHERE id=?`,
		principal.credential, now, key, release.ID); err != nil {
		return ArchiveRelease{}, insertError("confirm archive release", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE archive_protections SET revision=revision+1,frozen_at=NULL,freeze_reason=NULL WHERE id=?`, lock.ID); err != nil {
		return ArchiveRelease{}, err
	}
	release.ApprovedBy, release.ApprovedAt, release.ApprovalKey = &principal.credential, &now, &key
	if err := writeAudit(ctx, tx, principal.tenant, &principal.credential, "archive_release_approved", release.ID, release); err != nil {
		return ArchiveRelease{}, err
	}
	return release, tx.Commit()
}
