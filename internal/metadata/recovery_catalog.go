package metadata

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"strings"
	"time"
	"unicode/utf8"
)

const recoveryPointSelect = `SELECT id,write_epoch,checkpoint_seq,object_prefix,cursor_seq,LOWER(HEX(manifest_hash)),
	versions,verified_objects,delete_markers,pruned_objects,damaged_objects,state,created_at,expires_at,verified_at,
	expires_at>UTC_TIMESTAMP(6) FROM storage_recovery_points WHERE tenant_id=? AND bucket_id=?`

type RecoveryPoint struct {
	ID         uint64     `json:"recovery_point_id"`
	Epoch      uint64     `json:"write_epoch"`
	Checkpoint uint64     `json:"checkpoint_seq"`
	Prefix     string     `json:"prefix"`
	Cursor     uint64     `json:"verified_seq"`
	Manifest   string     `json:"manifest_hash"`
	Versions   uint64     `json:"version_count"`
	Objects    uint64     `json:"verified_objects"`
	Markers    uint64     `json:"delete_markers"`
	Pruned     uint64     `json:"pruned_objects"`
	Damaged    uint64     `json:"damaged_objects"`
	State      string     `json:"state"`
	CreatedAt  time.Time  `json:"created_at"`
	ExpiresAt  time.Time  `json:"expires_at"`
	VerifiedAt *time.Time `json:"verified_at,omitempty"`
	Active     bool       `json:"active"`
	BucketID   uint64     `json:"-"`
}

type RecoveryEntry struct {
	Sequence  uint64    `json:"source_seq"`
	Key       string    `json:"object_key"`
	Kind      string    `json:"kind"`
	Size      int64     `json:"bytes"`
	SHA256    *string   `json:"sha256,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	Version   uint64    `json:"version_id"`
	Result    string    `json:"result"`
	Pruned    bool      `json:"pruned"`
}

type RecoveryEntryPage struct {
	Point   RecoveryPoint   `json:"point"`
	Entries []RecoveryEntry `json:"entries"`
	Next    uint64          `json:"next,omitempty"`
}

func scanRecoveryPoint(row siteRow) (RecoveryPoint, error) {
	var p RecoveryPoint
	err := row.Scan(&p.ID, &p.Epoch, &p.Checkpoint, &p.Prefix, &p.Cursor, &p.Manifest, &p.Versions, &p.Objects,
		&p.Markers, &p.Pruned, &p.Damaged, &p.State, &p.CreatedAt, &p.ExpiresAt, &p.VerifiedAt, &p.Active)
	if err != nil {
		return p, lookupError("read recovery point", err)
	}
	return p, nil
}

func readRecoveryPoint(ctx context.Context, tx *sql.Tx, tenant, bucket, id uint64, lock bool) (RecoveryPoint, error) {
	tail := " AND id=?"
	if lock {
		tail += " FOR UPDATE"
	}
	point, err := scanRecoveryPoint(tx.QueryRowContext(ctx, recoveryPointSelect+tail, tenant, bucket, id))
	point.BucketID = bucket
	return point, err
}

func (s *Store) CreateRecoveryPoint(ctx context.Context, actor Principal, bucketName, prefix string, checkpoint *uint64) (RecoveryPoint, error) {
	if len(prefix) > 1024 || !utf8.ValidString(prefix) {
		return RecoveryPoint{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return RecoveryPoint{}, err
	}
	defer tx.Rollback()
	bucket, err := lockReplicationBucket(ctx, tx, actor, bucketName)
	if err != nil {
		return RecoveryPoint{}, err
	}
	rule, _, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
	if err != nil {
		return RecoveryPoint{}, err
	}
	if rule.PairedAt == nil {
		return RecoveryPoint{}, ErrConflict
	}
	top := rule.LocalSequence
	if rule.Role == "standby" {
		top = rule.Checkpoint
	}
	if checkpoint == nil {
		checkpoint = &top
	}
	if *checkpoint > top {
		return RecoveryPoint{}, ErrReplicaSequence
	}
	// The initial digest makes empty catalogs at different watermarks distinct.
	anchor, err := json.Marshal(struct {
		Checkpoint uint64 `json:"checkpoint_seq"`
		Prefix     string `json:"prefix"`
	}{*checkpoint, prefix})
	if err != nil {
		return RecoveryPoint{}, err
	}
	digest := sha256.Sum256(anchor)
	row, err := tx.ExecContext(ctx, `INSERT INTO storage_recovery_points
		(tenant_id,bucket_id,actor_id,write_epoch,checkpoint_seq,object_prefix,manifest_hash,expires_at)
		VALUES (?,?,?,?,?,?,?,UTC_TIMESTAMP(6)+INTERVAL 7 DAY)`, actor.tenant, bucket, actor.credential, rule.WriteEpoch, *checkpoint, []byte(prefix), digest[:])
	if err != nil {
		return RecoveryPoint{}, err
	}
	id, err := row.LastInsertId()
	if err != nil {
		return RecoveryPoint{}, err
	}
	query := `INSERT INTO storage_recovery_entries (point_id,tenant_id,bucket_id,source_seq,version_id,was_pruned)
		SELECT ?,v.tenant_id,v.bucket_id,v.bucket_sequence,v.id,v.pruned_at IS NOT NULL FROM object_versions v
		JOIN object_heads h ON h.id=v.head_id WHERE v.tenant_id=? AND v.bucket_id=? AND v.bucket_sequence<=?
		AND v.quarantined_at IS NULL AND h.object_key>=?`
	args := []any{id, actor.tenant, bucket, *checkpoint, []byte(prefix)}
	if upper := prefixCeiling(prefix); upper != nil {
		query += " AND h.object_key<?"
		args = append(args, upper)
	}
	query += " ORDER BY v.bucket_sequence"
	records, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return RecoveryPoint{}, err
	}
	count, err := records.RowsAffected()
	if err != nil {
		return RecoveryPoint{}, err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE storage_recovery_points SET versions=? WHERE id=?", count, id); err != nil {
		return RecoveryPoint{}, err
	}
	point, err := readRecoveryPoint(ctx, tx, actor.tenant, bucket, uint64(id), false)
	if err != nil {
		return point, err
	}
	if err := writeAudit(ctx, tx, actor.tenant, &actor.credential, "recovery_point_created", point.ID, point); err != nil {
		return point, err
	}
	return point, tx.Commit()
}

func (s *Store) ListRecoveryPoints(ctx context.Context, actor Principal, bucketName string, before uint64, limit int) ([]RecoveryPoint, error) {
	if limit < 1 || limit > 1000 {
		return nil, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, actor, bucketName)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, recoveryPointSelect+" AND (?=0 OR id<?) ORDER BY id DESC LIMIT ?", actor.tenant, bucket, before, before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	points := make([]RecoveryPoint, 0)
	for rows.Next() {
		point, err := scanRecoveryPoint(rows)
		if err != nil {
			return nil, err
		}
		points = append(points, point)
	}
	return points, rows.Err()
}

func (s *Store) RecoveryEntries(ctx context.Context, actor Principal, bucketName string, id, after uint64, prefix string, limit int) (RecoveryEntryPage, error) {
	if id == 0 || limit < 1 || limit > 1000 || len(prefix) > 1024 || !utf8.ValidString(prefix) {
		return RecoveryEntryPage{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return RecoveryEntryPage{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, actor, bucketName)
	if err != nil {
		return RecoveryEntryPage{}, err
	}
	point, err := readRecoveryPoint(ctx, tx, actor.tenant, bucket, id, false)
	if err != nil {
		return RecoveryEntryPage{}, err
	}
	if prefix == "" {
		prefix = point.Prefix
	}
	if !strings.HasPrefix(prefix, point.Prefix) {
		return RecoveryEntryPage{}, ErrInvalid
	}
	return readRecoveryEntries(ctx, tx, point, actor.tenant, bucket, after, prefix, limit)
}

func readRecoveryEntries(ctx context.Context, tx *sql.Tx, point RecoveryPoint, tenant, bucket, after uint64, prefix string, limit int) (RecoveryEntryPage, error) {
	out := RecoveryEntryPage{Point: point, Entries: make([]RecoveryEntry, 0)}
	query := `SELECT e.source_seq,h.object_key,v.kind,v.bytes,LOWER(HEX(v.digest)),v.created_at,v.id,e.result,e.was_pruned
		FROM storage_recovery_entries e JOIN object_versions v ON v.id=e.version_id JOIN object_heads h ON h.id=v.head_id
		WHERE e.point_id=? AND e.tenant_id=? AND e.bucket_id=? AND e.source_seq>? AND h.object_key>=?`
	args := []any{point.ID, tenant, bucket, after, []byte(prefix)}
	if upper := prefixCeiling(prefix); upper != nil {
		query += " AND h.object_key<?"
		args = append(args, upper)
	}
	rows, err := tx.QueryContext(ctx, query+" ORDER BY e.source_seq LIMIT ?", append(args, limit+1)...)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		if len(out.Entries) == limit {
			out.Next = out.Entries[len(out.Entries)-1].Sequence
			break
		}
		var entry RecoveryEntry
		if err := rows.Scan(&entry.Sequence, &entry.Key, &entry.Kind, &entry.Size, &entry.SHA256, &entry.CreatedAt,
			&entry.Version, &entry.Result, &entry.Pruned); err != nil {
			return out, err
		}
		out.Entries = append(out.Entries, entry)
	}
	return out, rows.Err()
}

func recoveryEntryDigest(h hash.Hash, previous []byte, entry RecoveryEntry) ([]byte, error) {
	raw, err := json.Marshal(struct {
		Sequence uint64    `json:"source_seq"`
		Key      string    `json:"object_key"`
		Kind     string    `json:"kind"`
		Size     int64     `json:"bytes"`
		SHA256   *string   `json:"sha256,omitempty"`
		Created  time.Time `json:"created_at"`
		Pruned   bool      `json:"pruned"`
	}{entry.Sequence, entry.Key, entry.Kind, entry.Size, entry.SHA256, entry.CreatedAt.UTC(), entry.Pruned})
	if err != nil {
		return nil, err
	}
	h.Reset()
	h.Write(previous)
	h.Write(raw)
	return h.Sum(nil), nil
}

func (s *Store) CommitRecoveryCheck(ctx context.Context, actor Principal, bucketName string, id, cursor uint64, results []string) (RecoveryPoint, error) {
	if len(results) > 128 {
		return RecoveryPoint{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return RecoveryPoint{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, actor, bucketName)
	if err != nil {
		return RecoveryPoint{}, err
	}
	if err := authorizeWrite(ctx, tx, actor, bucket, Admin); err != nil {
		return RecoveryPoint{}, err
	}
	point, err := readRecoveryPoint(ctx, tx, actor.tenant, bucket, id, true)
	if err != nil || point.State != "pending" {
		return point, err
	}
	if !point.Active || point.Cursor != cursor {
		return point, ErrConflict
	}
	page, err := readRecoveryEntries(ctx, tx, point, actor.tenant, bucket, cursor, point.Prefix, max(1, len(results)))
	if err != nil {
		return point, err
	}
	if len(results) != len(page.Entries) {
		return point, ErrInvalid
	}
	digest, err := hex.DecodeString(point.Manifest)
	if err != nil {
		return point, err
	}
	hash := sha256.New()
	for i, entry := range page.Entries {
		switch results[i] {
		case "verified":
			point.Objects++
		case "delete_marker":
			point.Markers++
		case "pruned":
			point.Pruned++
		case "damaged":
			point.Damaged++
		default:
			return point, ErrInvalid
		}
		if (entry.Kind == "delete_marker") != (results[i] == "delete_marker") || (entry.Pruned && entry.Kind == "object") != (results[i] == "pruned") {
			return point, ErrManifest
		}
		if _, err := tx.ExecContext(ctx, `UPDATE storage_recovery_entries SET result=? WHERE point_id=? AND source_seq=?`,
			results[i], id, entry.Sequence); err != nil {
			return point, err
		}
		digest, err = recoveryEntryDigest(hash, digest, entry)
		if err != nil {
			return point, err
		}
		point.Cursor = entry.Sequence
	}
	state := "pending"
	if page.Next == 0 {
		state = "verified"
		if point.Damaged > 0 {
			state = "incomplete"
		}
		point.Cursor = point.Checkpoint
	}
	if _, err := tx.ExecContext(ctx, `UPDATE storage_recovery_points SET cursor_seq=?,manifest_hash=?,verified_objects=?,
		delete_markers=?,pruned_objects=?,damaged_objects=?,state=?,verified_at=IF(?='pending',NULL,UTC_TIMESTAMP(6)) WHERE id=?`,
		point.Cursor, digest, point.Objects, point.Markers, point.Pruned, point.Damaged, state, state, id); err != nil {
		return point, err
	}
	point, err = readRecoveryPoint(ctx, tx, actor.tenant, bucket, id, false)
	if err != nil {
		return point, err
	}
	if state != "pending" {
		if err := writeAudit(ctx, tx, actor.tenant, &actor.credential, "recovery_point_verified", point.ID, point); err != nil {
			return point, err
		}
	}
	return point, tx.Commit()
}

var ErrRecoveryUnavailable = errors.New("recovery point is expired or unable to restore the requested object")

type RecoveryComparison struct {
	Local   RecoveryPoint `json:"local"`
	Peer    RecoveryPoint `json:"peer"`
	Mirrors bool          `json:"manifests_match"`
	Healthy bool          `json:"both_complete"`
}

type recoveryAttestation struct {
	Pair  string        `json:"pair_id"`
	Point RecoveryPoint `json:"point"`
}

func (s *Store) CompareRecoveryPoint(ctx context.Context, actor Principal, bucketName string, id uint64, attestation string) (RecoveryComparison, string, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return RecoveryComparison{}, "", err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, actor, bucketName)
	if err != nil {
		return RecoveryComparison{}, "", err
	}
	point, err := readRecoveryPoint(ctx, tx, actor.tenant, bucket, id, false)
	if err != nil {
		return RecoveryComparison{}, "", err
	}
	if point.State == "pending" {
		return RecoveryComparison{}, "", ErrRecoveryUnavailable
	}
	rule, signer, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
	if err != nil {
		return RecoveryComparison{}, "", err
	}
	out := RecoveryComparison{Local: point}
	if attestation == "" {
		proof, err := signSiteMessage(signer, "recovery-catalog", recoveryAttestation{Pair: rule.ID, Point: point})
		return out, proof, err
	}
	var other recoveryAttestation
	if !verifySiteMessage(rule.Peer, "recovery-catalog", attestation, &other) || other.Pair != rule.ID ||
		other.Point.Checkpoint != point.Checkpoint || other.Point.Prefix != point.Prefix || other.Point.State == "pending" {
		return out, "", ErrConflict
	}
	out.Peer = other.Point
	out.Mirrors = point.Manifest == other.Point.Manifest
	out.Healthy = point.State == "verified" && other.Point.State == "verified"
	return out, "", nil
}

func (s *Store) RecoveryObject(ctx context.Context, actor Principal, bucketName string, pointID, sequence uint64) (Object, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return Object{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, actor, bucketName)
	if err != nil {
		return Object{}, err
	}
	point, err := readRecoveryPoint(ctx, tx, actor.tenant, bucket, pointID, false)
	if err != nil {
		return Object{}, err
	}
	if !point.Active || point.State == "pending" {
		return Object{}, ErrRecoveryUnavailable
	}
	version, err := scanVersion(tx.QueryRowContext(ctx, versionSelect+`
		JOIN storage_recovery_entries e ON e.version_id=v.id AND e.tenant_id=v.tenant_id AND e.bucket_id=v.bucket_id
		WHERE e.point_id=? AND e.tenant_id=? AND e.bucket_id=? AND e.source_seq=? AND e.result='verified' AND v.quarantined_at IS NULL`, pointID, actor.tenant, bucket, sequence))
	if err != nil {
		return Object{}, err
	}
	if version.PrunedAt != nil {
		return Object{}, ErrRecoveryUnavailable
	}
	blocks, err := loadObjectBlocks(ctx, tx, actor.tenant, version)
	if err != nil {
		return Object{}, err
	}
	return Object{Version: version, Blocks: blocks}, tx.Commit()
}
