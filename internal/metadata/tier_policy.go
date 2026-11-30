package metadata

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

type TierPolicy struct {
	Prefix          string `json:"prefix"`
	Tag             string `json:"tag"`
	Value           string `json:"value"`
	MinimumAgeDays  int    `json:"minimum_age_days"`
	Source          string `json:"source"`
	Target          string `json:"target"`
	IntervalSeconds int    `json:"interval_seconds"`
}

func (p TierPolicy) valid() bool {
	return len(p.Prefix) <= 1024 && utf8.ValidString(p.Prefix) &&
		(p.Tag == "" || slug.MatchString(p.Tag)) && len(p.Value) <= 240 && utf8.ValidString(p.Value) &&
		p.MinimumAgeDays >= 0 && p.MinimumAgeDays <= 36500 &&
		((p.Source == "hot" && p.Target == "cold") || (p.Source == "cold" && p.Target == "hot")) &&
		p.IntervalSeconds >= 60 && p.IntervalSeconds <= 2592000
}

type TierDecision struct {
	Version uint64 `json:"version_id"`
	Key     string `json:"object_key"`
	Bytes   int64  `json:"bytes"`
	Reason  string `json:"reason"`
}

type TierPreview struct {
	PolicyID      uint64           `json:"policy_id,omitempty"`
	Policy        TierPolicy       `json:"policy"`
	Rate          TierRates        `json:"rate"`
	Count         int64            `json:"eligible_count"`
	Bytes         int64            `json:"eligible_bytes"`
	Rejections    map[string]int64 `json:"excluded_counts"`
	Sample        []TierDecision   `json:"sample"`
	DailySource   string           `json:"source_per_day"`
	DailyTarget   string           `json:"target_per_day"`
	MigrationCost string           `json:"migration_cost"`
}

func tierDecisions(ctx context.Context, tx *sql.Tx, bucket uint64, policy TierPolicy, after uint64, limit int) ([]TierDecision, error) {
	rows, err := tx.QueryContext(ctx, `SELECT v.id,h.object_key,v.bytes, CASE
		WHEN COALESCE(l.layer,'hot') <> ? THEN 'source_layer'
		WHEN LEFT(h.object_key,OCTET_LENGTH(?)) <> ? THEN 'prefix'
		WHEN ? <> '' AND NOT(COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(t.tags,?)) AS BINARY), '') = CAST(? AS BINARY)
			AND JSON_CONTAINS_PATH(t.tags,'one',?)) THEN 'tag'
		WHEN ? <> '' AND t.tags IS NULL THEN 'tag'
		WHEN v.created_at >= TIMESTAMPADD(DAY, -?, UTC_TIMESTAMP(6)) THEN 'too_recent'
		WHEN a.frozen_at IS NOT NULL OR a.retain_until > UTC_TIMESTAMP(6) THEN 'target_protection_unverified'
		ELSE 'eligible' END
		FROM object_versions v JOIN object_heads h ON h.id=v.head_id
		LEFT JOIN storage_tier_locations l ON l.version_id=v.id
		LEFT JOIN storage_version_tags t ON t.version_id=v.id
		LEFT JOIN archive_protections a ON a.version_id=v.id
		WHERE v.bucket_id=? AND v.id>? AND v.kind='object' AND v.pruned_at IS NULL AND v.quarantined_at IS NULL
		ORDER BY v.id LIMIT ?`,
		policy.Source, []byte(policy.Prefix), []byte(policy.Prefix), policy.Tag,
		"$."+policy.Tag, policy.Value, "$."+policy.Tag, policy.Tag, policy.MinimumAgeDays, bucket, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []TierDecision
	for rows.Next() {
		var item TierDecision
		if err := rows.Scan(&item.Version, &item.Key, &item.Bytes, &item.Reason); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func (s *Store) TierPolicy(ctx context.Context, principal Principal, name string, policy TierPolicy, publish bool) (TierPreview, error) {
	if !policy.valid() {
		return TierPreview{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return TierPreview{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, name)
	if err != nil {
		return TierPreview{}, err
	}
	if err := authorizeWrite(ctx, tx, principal, bucket, Admin); err != nil {
		return TierPreview{}, err
	}
	if publish {
		if _, err := guardBucketWriter(ctx, tx, bucket, requestWriteEpoch(ctx), false); err != nil {
			return TierPreview{}, err
		}
	}
	rate, err := currentTierRate(ctx, tx, bucket)
	if err != nil {
		return TierPreview{}, err
	}
	result := TierPreview{Policy: policy, Rate: rate, Rejections: map[string]int64{}, Sample: []TierDecision{}}
	var after uint64
	for {
		items, err := tierDecisions(ctx, tx, bucket, policy, after, 500)
		if err != nil {
			return TierPreview{}, err
		}
		if len(items) == 0 {
			break
		}
		for _, item := range items {
			if item.Reason == "eligible" {
				result.Count++
				result.Bytes += item.Bytes
			} else {
				result.Rejections[item.Reason]++
			}
		}
		result.Sample = append(result.Sample, items[:min(len(items), 100-len(result.Sample))]...)
		after = items[len(items)-1].Version
	}
	result.DailySource = tierEstimate(result.Bytes, rate.layer(policy.Source))
	result.DailyTarget = tierEstimate(result.Bytes, rate.layer(policy.Target))
	result.MigrationCost = tierEstimate(result.Bytes, rate.Migration)
	if publish {
		spec, err := json.Marshal(policy)
		if err != nil {
			return TierPreview{}, err
		}
		preview, err := json.Marshal(result)
		if err != nil {
			return TierPreview{}, err
		}
		row, err := tx.ExecContext(ctx, `INSERT INTO storage_tier_policies(bucket_id,spec,preview,rate_id) VALUES(?,?,?,?)`, bucket, spec, preview, rate.ID)
		if err != nil {
			return TierPreview{}, err
		}
		id, err := row.LastInsertId()
		if err != nil {
			return TierPreview{}, err
		}
		result.PolicyID = uint64(id)
		if err := writeAudit(ctx, tx, principal.tenant, &principal.credential, "tier_policy_published", result.PolicyID, result); err != nil {
			return TierPreview{}, err
		}
	}
	return result, tx.Commit()
}

func (s *Store) SetTierTags(ctx context.Context, principal Principal, name string, version uint64, tags map[string]string) error {
	if version == 0 || tags == nil || len(tags) > 32 {
		return ErrInvalid
	}
	for key, value := range tags {
		if !slug.MatchString(key) || len(value) > 240 || !utf8.ValidString(value) {
			return ErrInvalid
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, name)
	if err != nil {
		return err
	}
	if err := authorizeWrite(ctx, tx, principal, bucket, Write); err != nil {
		return err
	}
	if _, err := guardBucketWriter(ctx, tx, bucket, requestWriteEpoch(ctx), false); err != nil {
		return err
	}
	if _, err := tierVersion(ctx, tx, bucket, version); err != nil {
		return err
	}
	fields, err := json.Marshal(tags)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO storage_version_tags(version_id,tags) VALUES(?,?) ON DUPLICATE KEY UPDATE tags=?`, version, fields, fields); err != nil {
		return err
	}
	return tx.Commit()
}

func tierVersion(ctx context.Context, tx *sql.Tx, bucket, version uint64) (Version, error) {
	return scanVersion(tx.QueryRowContext(ctx, versionSelect+` WHERE v.bucket_id=? AND v.id=? AND v.kind='object'
		AND v.pruned_at IS NULL AND v.quarantined_at IS NULL`, bucket, version))
}

func currentTierPolicy(ctx context.Context, tx *sql.Tx, bucket uint64) (uint64, TierPolicy, error) {
	var id uint64
	var fields []byte
	var policy TierPolicy
	err := tx.QueryRowContext(ctx, `SELECT id,spec FROM storage_tier_policies WHERE bucket_id=? ORDER BY id DESC LIMIT 1`, bucket).Scan(&id, &fields)
	if err != nil {
		return 0, policy, err
	}
	return id, policy, json.Unmarshal(fields, &policy)
}

func (s *Store) TierSchedule(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `SELECT p.id,p.bucket_id FROM storage_tier_policies p
		WHERE p.next_at<=UTC_TIMESTAMP(6) AND p.id=(SELECT MAX(i.id) FROM storage_tier_policies i WHERE i.bucket_id=p.bucket_id)
		ORDER BY p.next_at,p.id LIMIT 20`)
	if err != nil {
		return err
	}
	type due struct{ id, bucket uint64 }
	var pending []due
	for rows.Next() {
		var item due
		if err := rows.Scan(&item.id, &item.bucket); err != nil {
			rows.Close()
			return err
		}
		pending = append(pending, item)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, item := range pending {
		if err := s.scheduleTierPolicy(ctx, item.id, item.bucket); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) scheduleTierPolicy(ctx context.Context, id, bucket uint64) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockReplicationTimeline(ctx, tx, bucket); err != nil {
		return err
	}
	current, policy, err := currentTierPolicy(ctx, tx, bucket)
	if err != nil {
		return err
	}
	if current != id {
		return nil
	}
	if changed, err := tx.ExecContext(ctx, `UPDATE storage_tier_policies SET next_at=TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6))
		WHERE id=? AND next_at<=UTC_TIMESTAMP(6)`, policy.IntervalSeconds, id); err != nil {
		return err
	} else if count, err := changed.RowsAffected(); err != nil || count == 0 {
		return err
	}
	epoch, err := tierWriterEpoch(ctx, tx, bucket)
	if errors.Is(err, ErrWriteEpoch) {
		return tx.Commit()
	}
	if err != nil {
		return err
	}
	var after uint64
	for {
		items, err := tierDecisions(ctx, tx, bucket, policy, after, 500)
		if err != nil {
			return err
		}
		if len(items) == 0 {
			break
		}
		for _, item := range items {
			if item.Reason != "eligible" {
				continue
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO storage_tier_jobs(version_id,tenant_id,bucket_id,kind,source_layer,target_layer,write_epoch,policy_id)
				SELECT id,tenant_id,bucket_id,'migration',?,?,?,? FROM object_versions WHERE id=?
				ON DUPLICATE KEY UPDATE
				next_at=IF((policy_id<>VALUES(policy_id) OR status='blocked') AND status<>'verifying',UTC_TIMESTAMP(6),next_at),
				source_layer=IF((policy_id<>VALUES(policy_id) OR status='blocked') AND status<>'verifying',VALUES(source_layer),source_layer),
				target_layer=IF((policy_id<>VALUES(policy_id) OR status='blocked') AND status<>'verifying',VALUES(target_layer),target_layer),
				write_epoch=IF((policy_id<>VALUES(policy_id) OR status='blocked') AND status<>'verifying',VALUES(write_epoch),write_epoch),
				reason=IF((policy_id<>VALUES(policy_id) OR status='blocked') AND status<>'verifying',NULL,reason),
				status=IF((policy_id<>VALUES(policy_id) OR status='blocked') AND status<>'verifying','pending',status),
				policy_id=IF(status='verifying',policy_id,VALUES(policy_id))`, policy.Source, policy.Target, epoch, id, item.Version); err != nil {
				return err
			}
		}
		after = items[len(items)-1].Version
	}
	return tx.Commit()
}

func tierWriterEpoch(ctx context.Context, tx *sql.Tx, bucket uint64) (uint64, error) {
	var epoch uint64
	var role string
	err := tx.QueryRowContext(ctx, `SELECT write_epoch,role FROM storage_replication_rules WHERE bucket_id=?`, bucket).Scan(&epoch, &role)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err == nil && role != "primary" {
		return 0, ErrWriteEpoch
	}
	return epoch, err
}

func validTierCurrency(code string) bool {
	return len(code) == 3 && strings.Trim(code, "ABCDEFGHIJKLMNOPQRSTUVWXYZ") == ""
}
