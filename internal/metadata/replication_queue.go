package metadata

import (
	"context"
	"database/sql"
	"time"
)

const replicationQueuePageSize = 40

type ReplicationQueueEntry struct {
	Sequence uint64    `json:"source_seq"`
	Key      string    `json:"object_key"`
	Kind     string    `json:"kind"`
	SHA256   *string   `json:"sha256,omitempty"`
	QueuedAt time.Time `json:"queued_at"`
	State    string    `json:"state"`
}

type ReplicationQueuePage struct {
	Entries   []ReplicationQueueEntry `json:"entries"`
	NextAfter uint64                  `json:"next_after,omitempty"`
}

type ReplicationQueueVersion struct {
	MissingParts  []int    `json:"missing_parts"`
	MissingHashes []string `json:"missing_hashes"`
}

func (s *Store) ReplicationQueue(ctx context.Context, principal Principal, bucketName string, after uint64) (ReplicationQueuePage, error) {
	out := ReplicationQueuePage{Entries: []ReplicationQueueEntry{}}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return out, err
	}
	rule, _, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
	if err != nil || rule.PairedAt == nil || rule.Role == "isolated" {
		return out, err
	}
	var rows *sql.Rows
	if rule.Role == "primary" {
		rows, err = tx.QueryContext(ctx, `SELECT v.bucket_sequence,h.object_key,v.kind,LOWER(HEX(v.digest)),v.created_at,'pending'
			FROM object_versions v JOIN object_heads h ON h.id=v.head_id AND h.bucket_id=v.bucket_id
			WHERE v.bucket_id=? AND v.bucket_sequence>? AND v.quarantined_at IS NULL
			ORDER BY v.bucket_sequence LIMIT ?`, bucket, max(after, rule.Acknowledged), replicationQueuePageSize+1)
	} else {
		rows, err = tx.QueryContext(ctx, `SELECT source_seq,JSON_UNQUOTE(JSON_EXTRACT(entry,'$.object_key')),
			JSON_UNQUOTE(JSON_EXTRACT(entry,'$.kind')),JSON_UNQUOTE(JSON_EXTRACT(entry,'$.sha256')),received_at,
			IF(validated_at IS NULL,'receiving','validated') FROM storage_replication_stages
			WHERE pair_id=UNHEX(?) AND write_epoch=? AND source_seq>? AND published_version_id IS NULL
			ORDER BY source_seq LIMIT ?`, rule.ID, rule.WriteEpoch, max(after, rule.Checkpoint), replicationQueuePageSize+1)
	}
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var entry ReplicationQueueEntry
		if err := rows.Scan(&entry.Sequence, &entry.Key, &entry.Kind, &entry.SHA256, &entry.QueuedAt, &entry.State); err != nil {
			return out, err
		}
		out.Entries = append(out.Entries, entry)
	}
	if len(out.Entries) > replicationQueuePageSize {
		out.Entries = out.Entries[:replicationQueuePageSize]
		out.NextAfter = out.Entries[len(out.Entries)-1].Sequence
	}
	return out, rows.Err()
}

func (s *Store) ReplicationQueueVersion(ctx context.Context, principal Principal, bucketName string, sequence uint64) (ReplicationQueueVersion, error) {
	out := ReplicationQueueVersion{MissingParts: []int{}, MissingHashes: []string{}}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return out, err
	}
	rule, _, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
	if err != nil {
		return out, err
	}
	if rule.Role != "standby" || rule.PairedAt == nil || sequence <= rule.Checkpoint {
		return out, ErrNotFound
	}
	stage, err := readReplicaStage(ctx, tx, ReplicaRequest{Pair: rule.ID, Sequence: sequence})
	if err != nil {
		return out, err
	}
	if stage.epoch != rule.WriteEpoch || stage.version != nil {
		return out, ErrNotFound
	}
	out.MissingParts, err = missingReplicaParts(ctx, tx, rule.ID, stage)
	if err != nil {
		return out, err
	}
	for _, number := range out.MissingParts {
		out.MissingHashes = append(out.MissingHashes, stage.Manifest.Parts[number-1].SHA256)
	}
	return out, nil
}
