package metadata

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"
)

var (
	ErrTierRestore     = errors.New("cold object must be restored before download")
	ErrTierUnavailable = errors.New("tier backend is unavailable")
)

type TierJob struct {
	ID             uint64     `json:"job_id"`
	Version        uint64     `json:"version_id"`
	Kind           string     `json:"kind"`
	Status         string     `json:"status"`
	Attempts       uint32     `json:"attempts"`
	Source         string     `json:"source_layer"`
	Target         string     `json:"target_layer"`
	Reason         *string    `json:"reason,omitempty"`
	Next           time.Time  `json:"next_at"`
	AvailableUntil *time.Time `json:"available_until,omitempty"`
	Tenant         uint64     `json:"-"`
	Bucket         uint64     `json:"-"`
	Epoch          uint64     `json:"-"`
	Policy         *uint64    `json:"-"`
	ReleaseAfter   *uint32    `json:"-"`
	Location       *string    `json:"-"`
}

type TierState struct {
	Layer    string   `json:"layer"`
	Restore  *TierJob `json:"restore,omitempty"`
	Location string   `json:"-"`
}

const tierJobSelect = `SELECT id,version_id,kind,
	IF(kind='restore' AND status='complete' AND available_until<=UTC_TIMESTAMP(6),'expired',status),
	attempts,source_layer,target_layer,reason,next_at,available_until,
	tenant_id,bucket_id,write_epoch,policy_id,release_after,location FROM storage_tier_jobs`

func scanTierJob(row interface{ Scan(...any) error }) (TierJob, error) {
	var job TierJob
	err := row.Scan(&job.ID, &job.Version, &job.Kind, &job.Status, &job.Attempts, &job.Source, &job.Target, &job.Reason,
		&job.Next, &job.AvailableUntil, &job.Tenant, &job.Bucket, &job.Epoch, &job.Policy, &job.ReleaseAfter, &job.Location)
	return job, err
}

func tierState(ctx context.Context, tx *sql.Tx, version uint64) (TierState, error) {
	state := TierState{Layer: "hot"}
	var location *string
	err := tx.QueryRowContext(ctx, `SELECT layer,location FROM storage_tier_locations WHERE version_id=?`, version).Scan(&state.Layer, &location)
	if errors.Is(err, sql.ErrNoRows) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	if location != nil {
		state.Location = *location
	}
	if state.Layer != "cold" {
		return state, nil
	}
	job, err := scanTierJob(tx.QueryRowContext(ctx, tierJobSelect+` WHERE version_id=? AND kind='restore'`, version))
	if errors.Is(err, sql.ErrNoRows) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	state.Restore = &job
	return state, nil
}

func (s *Store) VersionTier(ctx context.Context, principal Principal, name string, version uint64, restoreSeconds uint32) (TierState, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return TierState{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, name)
	if err != nil {
		return TierState{}, err
	}
	if restoreSeconds > 0 {
		if restoreSeconds < 60 || restoreSeconds > 604800 {
			return TierState{}, ErrInvalid
		}
		if err := lockReplicationTimeline(ctx, tx, bucket); err != nil {
			return TierState{}, err
		}
	}
	v, err := tierVersion(ctx, tx, bucket, version)
	if err != nil {
		return TierState{}, err
	}
	state, err := tierState(ctx, tx, version)
	if err != nil || restoreSeconds == 0 {
		return state, err
	}
	if state.Layer != "cold" {
		return state, ErrConflict
	}
	if state.Restore != nil && state.Restore.Status != "expired" && state.Restore.Status != "blocked" {
		return state, nil
	}
	if _, err := currentTierRate(ctx, tx, bucket); err != nil {
		return state, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO storage_tier_jobs
		(version_id,tenant_id,bucket_id,kind,source_layer,target_layer,write_epoch,release_after)
		VALUES(?,?,?,'restore','cold','hot',0,?)
		ON DUPLICATE KEY UPDATE status='pending',next_at=UTC_TIMESTAMP(6),
		available_until=NULL,location=NULL,reason=NULL,release_after=?`, v.ID, principal.tenant, bucket, restoreSeconds, restoreSeconds)
	if err != nil {
		return state, err
	}
	state, err = tierState(ctx, tx, version)
	if err != nil {
		return state, err
	}
	if err := writeAudit(ctx, tx, principal.tenant, &principal.credential, "tier_restore_requested", state.Restore.ID, state.Restore); err != nil {
		return state, err
	}
	return state, tx.Commit()
}

func (s *Store) TierJobs(ctx context.Context, principal Principal, name string, before uint64, limit int) ([]TierJob, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, name)
	if err != nil {
		return nil, err
	}
	if err := authorizeWrite(ctx, tx, principal, bucket, Admin); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, tierJobSelect+` WHERE bucket_id=? AND (?=0 OR id<?) ORDER BY id DESC LIMIT ?`, bucket, before, before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []TierJob{}
	for rows.Next() {
		item, err := scanTierJob(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (s *Store) ClaimTierJob(ctx context.Context, lease time.Duration) (TierJob, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return TierJob{}, err
	}
	defer tx.Rollback()
	job, err := scanTierJob(tx.QueryRowContext(ctx, tierJobSelect+` WHERE status IN('pending','retry','verifying')
		AND next_at<=UTC_TIMESTAMP(6) ORDER BY next_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`))
	if errors.Is(err, sql.ErrNoRows) {
		return job, ErrNotFound
	}
	if err != nil {
		return job, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE storage_tier_jobs SET status='verifying',attempts=attempts+1,
		next_at=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),reason=NULL WHERE id=?`, lease.Microseconds(), job.ID); err != nil {
		return job, err
	}
	job.Attempts++
	job.Status = "verifying"
	return job, tx.Commit()
}

func (s *Store) TierSource(ctx context.Context, job TierJob) (Object, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return Object{}, err
	}
	defer tx.Rollback()
	v, err := tierVersion(ctx, tx, job.Bucket, job.Version)
	if err != nil {
		return Object{}, err
	}
	state, err := tierState(ctx, tx, v.ID)
	if err != nil {
		return Object{}, err
	}
	o := Object{Version: v, Tier: state}
	if job.Kind == "migration" {
		o.Blocks, err = loadObjectBlocks(ctx, tx, job.Tenant, v)
	}
	if err != nil {
		return Object{}, err
	}
	return o, tx.Commit()
}

func (s *Store) RetryTierJob(ctx context.Context, job TierJob, reason string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE storage_tier_jobs SET status='retry',reason=?,
		next_at=TIMESTAMPADD(SECOND,LEAST(300,attempts*5),UTC_TIMESTAMP(6))
		WHERE id=? AND status='verifying' AND attempts=?`, reason, job.ID, job.Attempts)
	return err
}

func (s *Store) FinishTierJob(ctx context.Context, job TierJob, candidate string) (bool, error) {
	if job.Target == "cold" || job.Kind == "restore" {
		if raw, err := hex.DecodeString(candidate); err != nil || len(raw) != 16 {
			return false, ErrInvalid
		}
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err := lockReplicationTimeline(ctx, tx, job.Bucket); err != nil {
		return false, err
	}
	actual, err := scanTierJob(tx.QueryRowContext(ctx, tierJobSelect+` WHERE id=? FOR UPDATE`, job.ID))
	if err != nil {
		return false, err
	}
	if actual.Attempts != job.Attempts || actual.Status != "verifying" {
		return false, nil
	}
	var pruned, quarantined *time.Time
	var bytes int64
	var sequence uint64
	if err := tx.QueryRowContext(ctx, `SELECT bytes,pruned_at,quarantined_at,bucket_sequence FROM object_versions
		WHERE id=? AND bucket_id=? FOR UPDATE`, job.Version, job.Bucket).Scan(&bytes, &pruned, &quarantined, &sequence); err != nil {
		return false, err
	}
	reason, err := tierCompletionBlock(ctx, tx, actual, sequence, pruned != nil || quarantined != nil)
	if err != nil {
		return false, err
	}
	if reason != "" {
		status := "blocked"
		if reason == "replica_lag" {
			status = "retry"
		}
		if _, err := tx.ExecContext(ctx, `UPDATE storage_tier_jobs SET status=?,reason=?,
			next_at=TIMESTAMPADD(SECOND,LEAST(300,attempts*5),UTC_TIMESTAMP(6)) WHERE id=?`, status, reason, job.ID); err != nil {
			return false, err
		}
		return false, tx.Commit()
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, `SELECT UTC_TIMESTAMP(6)`).Scan(&now); err != nil {
		return false, err
	}
	if actual.Kind == "restore" {
		if err := publishTierRestore(ctx, tx, actual, candidate, bytes, now); err != nil {
			return false, err
		}
	} else {
		if err := publishTierMigration(ctx, tx, actual, candidate, bytes, now); err != nil {
			return false, err
		}
	}
	if err := writeAudit(ctx, tx, job.Tenant, nil, "tier_"+job.Kind+"_completed", job.ID, map[string]any{"version_id": job.Version, "target": job.Target, "attempt": job.Attempts}); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func tierCompletionBlock(ctx context.Context, tx *sql.Tx, job TierJob, sequence uint64, unavailable bool) (string, error) {
	if unavailable {
		return "version_unavailable", nil
	}
	state, err := tierState(ctx, tx, job.Version)
	if err != nil {
		return "", err
	}
	if state.Layer != job.Source {
		return "source_changed", nil
	}
	if job.Kind == "restore" {
		return "", nil
	}
	epoch, err := tierWriterEpoch(ctx, tx, job.Bucket)
	if errors.Is(err, ErrWriteEpoch) || err == nil && epoch != job.Epoch {
		return "write_epoch_changed", nil
	}
	if err != nil {
		return "", err
	}
	id, policy, err := currentTierPolicy(ctx, tx, job.Bucket)
	if err != nil {
		return "", err
	}
	if job.Policy == nil || id != *job.Policy {
		return "policy_changed", nil
	}
	items, err := tierDecisions(ctx, tx, job.Bucket, policy, job.Version-1, 1)
	if err != nil {
		return "", err
	}
	if len(items) != 1 || items[0].Version != job.Version {
		return "version_unavailable", nil
	}
	if items[0].Reason != "eligible" {
		return items[0].Reason, nil
	}
	if epoch != 0 {
		var acknowledged uint64
		if err := tx.QueryRowContext(ctx, `SELECT acknowledged_seq FROM storage_replication_rules WHERE bucket_id=?`, job.Bucket).
			Scan(&acknowledged); err != nil {
			return "", err
		}
		if acknowledged < sequence {
			return "replica_lag", nil
		}
	}
	return "", nil
}

func publishTierRestore(ctx context.Context, tx *sql.Tx, job TierJob, candidate string, bytes int64, now time.Time) error {
	until := now.Add(time.Duration(*job.ReleaseAfter) * time.Second)
	if _, err := tx.ExecContext(ctx, `UPDATE storage_tier_jobs SET status='complete',location=?,available_until=?,reason=NULL WHERE id=?`,
		candidate, until, job.ID); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO storage_tier_usage(version_id,bucket_id,metric,bytes,start_at,end_at)
		VALUES(?,?,'restore',?,?,?)`, job.Version, job.Bucket, bytes, now, until)
	return err
}

func publishTierMigration(ctx context.Context, tx *sql.Tx, job TierJob, candidate string, bytes int64, now time.Time) error {
	if _, err := tx.ExecContext(ctx, `UPDATE storage_tier_usage SET end_at=? WHERE version_id=? AND end_at IS NULL`, now, job.Version); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO storage_tier_usage(version_id,bucket_id,metric,bytes,start_at,end_at)
		VALUES(?,?,'migration',?,?,?),(?,?,?,?,?,NULL)`, job.Version, job.Bucket, bytes, now, now, job.Version, job.Bucket, job.Target, bytes, now); err != nil {
		return err
	}
	var location *string
	if candidate != "" {
		location = &candidate
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO storage_tier_locations(version_id,layer,location,changed_at)
		VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE layer=?,location=?,changed_at=?`, job.Version, job.Target, location, now, job.Target, location, now); err != nil {
		return err
	}
	if job.Target == "hot" {
		if _, err := tx.ExecContext(ctx, `UPDATE storage_tier_usage SET end_at=? WHERE version_id=? AND metric='restore' AND end_at>?`, now, job.Version, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE storage_tier_jobs SET status='expired' WHERE version_id=? AND kind='restore'`, job.Version); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `UPDATE storage_tier_jobs SET status='complete',reason=NULL WHERE id=?`, job.ID)
	return err
}

func NewTierLocation() string {
	var token [16]byte
	rand.Read(token[:])
	return hex.EncodeToString(token[:])
}

func (s *Store) KeepTierFile(ctx context.Context, name string, hot bool) (bool, error) {
	var keep bool
	if hot {
		err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM storage_tier_jobs j JOIN object_versions v ON v.id=j.version_id
			WHERE j.kind='restore' AND j.status='complete' AND j.location=? AND j.available_until>UTC_TIMESTAMP(6)
			AND v.pruned_at IS NULL AND v.quarantined_at IS NULL)`, name).Scan(&keep)
		return keep, err
	}
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM storage_tier_locations l JOIN object_versions v ON v.id=l.version_id
		WHERE l.layer='cold' AND l.location=? AND v.pruned_at IS NULL AND v.quarantined_at IS NULL)`, name).Scan(&keep)
	return keep, err
}
