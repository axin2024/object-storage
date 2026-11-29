package metadata

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

type Usage struct {
	Quota             int64 `json:"quota_bytes"`
	Reserved          int64 `json:"reserved_bytes"`
	Live              int64 `json:"live_bytes"`
	RetainedHistory   int64 `json:"retained_history_bytes"`
	Uploaded          int64 `json:"confirmed_temporary_bytes"`
	Staging           int64 `json:"staging_temporary_bytes"`
	DistinctBlocks    int64 `json:"distinct_live_block_bytes"`
	PhysicalReserved  int64 `json:"physical_reserved_bytes"`
	PhysicalHealthy   int64 `json:"physical_healthy_bytes"`
	PhysicalUnhealthy int64 `json:"physical_unverified_bytes"`
}

func (s *Store) SetQuota(ctx context.Context, principal Principal, quota int64) (Tenant, error) {
	if quota < 1 {
		return Tenant{}, ErrInvalid
	}
	if !principal.allows(0, Admin) {
		return Tenant{}, ErrForbidden
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Tenant{}, err
	}
	defer tx.Rollback()
	if err := authorizeWrite(ctx, tx, principal, 0, Admin); err != nil {
		return Tenant{}, err
	}
	tenant := Tenant{ID: principal.tenant}
	var allocated int64
	if err := tx.QueryRowContext(ctx, `SELECT name, quota_bytes, retained_bytes + reserved_bytes FROM tenants WHERE id = ? FOR UPDATE`,
		tenant.ID).Scan(&tenant.Name, &tenant.Quota, &allocated); err != nil {
		return Tenant{}, lookupError("lock quota for adjustment", err)
	}
	if quota < allocated {
		return Tenant{}, ErrQuota
	}
	if quota == tenant.Quota {
		return tenant, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tenants SET quota_bytes = ? WHERE id = ?`, quota, tenant.ID); err != nil {
		return Tenant{}, err
	}
	if err := writeAudit(ctx, tx, tenant.ID, &principal.credential, "quota_updated", tenant.ID, map[string]int64{"previous_bytes": tenant.Quota, "quota_bytes": quota}); err != nil {
		return Tenant{}, err
	}
	tenant.Quota = quota
	return tenant, tx.Commit()
}

func (s *Store) Usage(ctx context.Context, principal Principal) (Usage, error) {
	if !principal.allows(0, Admin) {
		return Usage{}, ErrForbidden
	}
	var usage Usage
	var retained int64
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return usage, err
	}
	defer tx.Rollback()
	err = tx.QueryRowContext(ctx, `SELECT t.quota_bytes, t.reserved_bytes, t.retained_bytes FROM tenants t
		JOIN credentials c ON c.tenant_id = t.id WHERE t.id = ? AND c.id = ? AND c.bucket_id IS NULL
		AND c.permission = 'admin' AND c.revoked_at IS NULL AND c.expires_at > UTC_TIMESTAMP(6)`, principal.tenant, principal.credential).
		Scan(&usage.Quota, &usage.Reserved, &retained)
	if err != nil {
		return Usage{}, lookupError("read tenant usage authorization", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(v.bytes), 0) FROM object_heads h
		JOIN object_versions v ON v.id = h.current_version_id WHERE h.tenant_id = ? AND v.kind = 'object'`, principal.tenant).
		Scan(&usage.Live); err != nil {
		return Usage{}, fmt.Errorf("sum live object bytes: %w", err)
	}
	usage.RetainedHistory = retained - usage.Live
	if err := tx.QueryRowContext(ctx, `SELECT
		(SELECT COALESCE(SUM(active_bytes), 0) FROM uploads WHERE tenant_id = ? AND state = 'open'),
		(SELECT COALESCE(SUM(b.bytes), 0) FROM part_stages p JOIN blocks b ON b.id = p.block_id WHERE p.tenant_id = ?)`,
		principal.tenant, principal.tenant).Scan(&usage.Uploaded, &usage.Staging); err != nil {
		return Usage{}, fmt.Errorf("sum temporary bytes: %w", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(b.bytes), 0) FROM blocks b WHERE b.tenant_id = ?
		AND EXISTS(SELECT 1 FROM manifest_parts p JOIN object_heads h ON h.current_version_id = p.version_id WHERE p.block_id = b.id)`,
		principal.tenant).Scan(&usage.DistinctBlocks); err != nil {
		return Usage{}, fmt.Errorf("sum distinct live data: %w", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(b.bytes), 0), COALESCE(SUM(IF(r.state = 'healthy', b.bytes, 0)), 0)
		FROM blocks b JOIN replicas r ON r.block_id = b.id WHERE b.tenant_id = ? AND r.state != 'deleted'`,
		principal.tenant).Scan(&usage.PhysicalReserved, &usage.PhysicalHealthy); err != nil {
		return Usage{}, fmt.Errorf("sum physical replica reservations: %w", err)
	}
	usage.PhysicalUnhealthy = usage.PhysicalReserved - usage.PhysicalHealthy
	return usage, tx.Commit()
}

type AuditEvent struct {
	ID           uint64          `json:"id"`
	CredentialID *uint64         `json:"credential_id,omitempty"`
	Type         string          `json:"type"`
	TargetID     uint64          `json:"target_id"`
	Details      json.RawMessage `json:"details"`
	OccurredAt   time.Time       `json:"occurred_at"`
}

func (s *Store) ListAudit(ctx context.Context, principal Principal, before uint64, limit int) ([]AuditEvent, error) {
	if !principal.allows(0, Admin) {
		return nil, ErrForbidden
	}
	if limit < 1 || limit > 1000 {
		return nil, ErrInvalid
	}
	rows, err := s.db.QueryContext(ctx, `SELECT a.id, a.credential_id, a.event_type, a.target_id, a.details, a.occurred_at
		FROM audit_events a JOIN credentials c ON c.tenant_id = a.tenant_id
		WHERE c.id = ? AND a.tenant_id = ? AND c.bucket_id IS NULL AND c.permission = 'admin'
		AND c.revoked_at IS NULL AND c.expires_at > UTC_TIMESTAMP(6) AND (? = 0 OR a.id < ?)
		ORDER BY a.id DESC LIMIT ?`, principal.credential, principal.tenant, before, before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]AuditEvent, 0, limit)
	for rows.Next() {
		var event AuditEvent
		if err := rows.Scan(&event.ID, &event.CredentialID, &event.Type, &event.TargetID, &event.Details, &event.OccurredAt); err != nil {
			return nil, err
		}
		items = append(items, event)
	}
	return items, rows.Err()
}

type PartHealth struct {
	Number    int             `json:"part_number"`
	State     *string         `json:"check_state,omitempty"`
	Attempt   *uint64         `json:"check_attempt,omitempty"`
	CheckedAt *time.Time      `json:"checked_at,omitempty"`
	Healthy   int             `json:"healthy_copies"`
	Target    int             `json:"target_copies"`
	Mismatch  *DigestMismatch `json:"last_digest_mismatch,omitempty"`
}

type DigestMismatch struct {
	Attempt   uint64    `json:"check_attempt"`
	CheckedAt time.Time `json:"checked_at"`
	Expected  string    `json:"expected_sha256"`
	Observed  []string  `json:"observed_sha256"`
}

type Integrity struct {
	Version Version      `json:"version"`
	Parts   []PartHealth `json:"parts"`
}

func (s *Store) ObjectIntegrity(ctx context.Context, principal Principal, bucket, key string, versionID uint64) (Integrity, error) {
	object, err := s.Object(ctx, principal, bucket, key, versionID, false)
	if err != nil {
		return Integrity{}, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT p.part_number, b.last_check_state, c.attempt, c.checked_at, bk.replica_count,
		(SELECT COUNT(*) FROM replicas r JOIN nodes n ON n.id = r.node_id WHERE r.block_id = b.id AND r.state = 'healthy' AND n.state = 'active'),
		b.digest, m.attempt, m.checked_at, m.observed_mismatches
		FROM manifest_parts p JOIN blocks b ON b.id = p.block_id JOIN buckets bk ON bk.id = ?
		LEFT JOIN block_checks c ON c.block_id = b.id AND c.attempt = (
			SELECT latest.attempt FROM block_checks latest WHERE latest.block_id = b.id ORDER BY latest.attempt DESC LIMIT 1)
		LEFT JOIN block_checks m ON m.block_id = b.id AND m.attempt = b.last_mismatch_attempt
		WHERE p.version_id = ? AND p.tenant_id = ? ORDER BY p.part_number`, object.BucketID, object.ID, principal.tenant)
	if err != nil {
		return Integrity{}, err
	}
	defer rows.Close()
	result := Integrity{Version: object.Version, Parts: make([]PartHealth, 0)}
	for rows.Next() {
		var row PartHealth
		var digest, observed []byte
		var attempt *uint64
		var checked *time.Time
		if err := rows.Scan(&row.Number, &row.State, &row.Attempt, &row.CheckedAt, &row.Target, &row.Healthy,
			&digest, &attempt, &checked, &observed); err != nil {
			return Integrity{}, err
		}
		if attempt != nil && checked != nil {
			mismatch := DigestMismatch{Attempt: *attempt, CheckedAt: *checked, Expected: hex.EncodeToString(digest)}
			if err := json.Unmarshal(observed, &mismatch.Observed); err != nil {
				return Integrity{}, fmt.Errorf("decode observed digests: %w", err)
			}
			row.Mismatch = &mismatch
		}
		result.Parts = append(result.Parts, row)
	}
	return result, rows.Err()
}
