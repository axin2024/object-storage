package metadata

import (
	"context"
	"database/sql"
	"time"
)

type ObjectReport struct {
	Format                string       `json:"format"`
	Bucket                string       `json:"bucket"`
	GeneratedAt           time.Time    `json:"generated_at"`
	CredentialID          uint64       `json:"credential_id"`
	Version               Version      `json:"version"`
	DistinctBytes         int64        `json:"distinct_block_bytes"`
	PhysicalReservedBytes int64        `json:"physical_reserved_bytes"`
	PhysicalHealthyBytes  int64        `json:"physical_healthy_bytes"`
	PhysicalPendingBytes  int64        `json:"physical_unverified_bytes"`
	Parts                 []ReportPart `json:"parts"`
}

type ReportPart struct {
	PartHealth
	Bytes    int64           `json:"block_bytes"`
	Attempt  uint64          `json:"check_attempt"`
	Replicas []ReportReplica `json:"replicas"`
}

type ReportReplica struct {
	Node      string     `json:"node"`
	NodeState string     `json:"node_state"`
	State     string     `json:"replica_state"`
	CheckedAt *time.Time `json:"checked_at,omitempty"`
}

func (s *Store) ExportObject(ctx context.Context, principal Principal, bucket, key string, versionID uint64) (ObjectReport, error) {
	if !validObjectKey(key) {
		return ObjectReport{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return ObjectReport{}, err
	}
	defer tx.Rollback()
	bucketID, _, err := scopedBucket(ctx, tx, principal, bucket)
	if err != nil {
		return ObjectReport{}, err
	}
	if !principal.CanAdmin(bucketID) {
		return ObjectReport{}, ErrForbidden
	}
	version, err := loadObjectVersion(ctx, tx, principal.tenant, bucketID, key, versionID)
	if err != nil {
		return ObjectReport{}, err
	}
	if version.Kind == "delete_marker" {
		return ObjectReport{}, ErrNotFound
	}
	if version.PrunedAt != nil {
		return ObjectReport{}, ErrVersionPruned
	}
	report := ObjectReport{
		Format: "object-storage/object-report-v1", Bucket: bucket, GeneratedAt: time.Now().UTC(),
		CredentialID: principal.credential, Version: version, Parts: make([]ReportPart, 0),
	}
	if err := loadObjectReportParts(ctx, tx, principal.tenant, &report); err != nil {
		return ObjectReport{}, err
	}
	return report, tx.Commit()
}

func loadObjectReportParts(ctx context.Context, tx *sql.Tx, tenant uint64, report *ObjectReport) error {
	rows, err := tx.QueryContext(ctx, `SELECT p.part_number, b.id, b.bytes, bk.replica_count, c.state, COALESCE(c.attempt, 0),
		c.checked_at, n.name, n.state, r.state, r.checked_at
		FROM manifest_parts p JOIN blocks b ON b.id = p.block_id JOIN buckets bk ON bk.id = ?
		LEFT JOIN block_checks c ON c.block_id = b.id AND c.attempt = (SELECT MAX(previous.attempt) FROM block_checks previous WHERE previous.block_id = b.id)
		LEFT JOIN replicas r ON r.block_id = b.id AND r.state != 'deleted'
		LEFT JOIN nodes n ON n.id = r.node_id
		WHERE p.version_id = ? AND p.tenant_id = ? ORDER BY p.part_number, n.name`, report.Version.BucketID, report.Version.ID, tenant)
	if err != nil {
		return err
	}
	defer rows.Close()
	firstPart := make(map[uint64]int)
	for rows.Next() {
		var part ReportPart
		var block uint64
		var name, nodeState, replicaState *string
		var checked *time.Time
		if err := rows.Scan(&part.Number, &block, &part.Bytes, &part.Target, &part.State, &part.Attempt,
			&part.CheckedAt, &name, &nodeState, &replicaState, &checked); err != nil {
			return err
		}
		if len(report.Parts) == 0 || report.Parts[len(report.Parts)-1].Number != part.Number {
			part.Replicas = make([]ReportReplica, 0)
			report.Parts = append(report.Parts, part)
		}
		if _, known := firstPart[block]; !known {
			firstPart[block] = part.Number
			report.DistinctBytes += part.Bytes
		}
		if name == nil {
			continue
		}
		current := &report.Parts[len(report.Parts)-1]
		current.Replicas = append(current.Replicas, ReportReplica{Node: *name, NodeState: *nodeState, State: *replicaState, CheckedAt: checked})
		if *replicaState == "healthy" && *nodeState == "active" {
			current.Healthy++
		}
		if firstPart[block] == part.Number {
			report.PhysicalReservedBytes += part.Bytes
			if *replicaState == "healthy" {
				report.PhysicalHealthyBytes += part.Bytes
			}
		}
	}
	report.PhysicalPendingBytes = report.PhysicalReservedBytes - report.PhysicalHealthyBytes
	return rows.Err()
}
