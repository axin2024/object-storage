package metadata

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

const MaxDeleteBatchItems = 50

type DeleteBatchItem struct {
	Key             string `json:"object_key"`
	ExpectedVersion uint64 `json:"expected_version"`
}

type DeleteBatchResult struct {
	DeleteBatchItem
	State     string `json:"state"`
	Reason    string `json:"reason,omitempty"`
	VersionID uint64 `json:"delete_marker_id,omitempty"`
	Revision  uint64 `json:"delete_marker_revision,omitempty"`
}

type DeleteBatch struct {
	ID           uint64              `json:"batch_id"`
	Key          string              `json:"request_key"`
	Bucket       string              `json:"bucket"`
	CredentialID uint64              `json:"credential_id"`
	State        string              `json:"state"`
	Items        []DeleteBatchResult `json:"items"`
	CreatedAt    time.Time           `json:"created_at"`
	UpdatedAt    time.Time           `json:"updated_at"`
}

type deleteBatchRecord struct {
	DeleteBatch
	digest   []byte
	nextItem int
	epoch    uint64
}

type DeleteBatchSummary struct {
	ID           uint64    `json:"batch_id"`
	Key          string    `json:"request_key"`
	TotalItems   int       `json:"total_items"`
	HandledItems int       `json:"handled_items"`
	CreatedAt    time.Time `json:"created_at"`
}

func (s *Store) ListDeleteBatches(ctx context.Context, principal Principal, bucket string, before uint64) ([]DeleteBatchSummary, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	bucketID, err := readableBatchBucket(ctx, tx, principal, bucket)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, request_key, JSON_LENGTH(items), next_item, created_at FROM object_delete_batches
		WHERE tenant_id = ? AND bucket_id = ? AND credential_id = ? AND (? = 0 OR id < ?) ORDER BY id DESC LIMIT 25`,
		principal.tenant, bucketID, principal.credential, before, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]DeleteBatchSummary, 0, 25)
	for rows.Next() {
		var item DeleteBatchSummary
		if err := rows.Scan(&item.ID, &item.Key, &item.TotalItems, &item.HandledItems, &item.CreatedAt); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, tx.Commit()
}

func (s *Store) PrepareDeleteBatch(ctx context.Context, principal Principal, bucket, key string, items []DeleteBatchItem) (DeleteBatch, error) {
	if !slug.MatchString(key) || len(items) == 0 || len(items) > MaxDeleteBatchItems {
		return DeleteBatch{}, ErrInvalid
	}
	seen := make(map[string]bool, len(items))
	results := make([]DeleteBatchResult, len(items))
	for index, item := range items {
		if !validObjectKey(item.Key) || item.ExpectedVersion == 0 || seen[item.Key] {
			return DeleteBatch{}, ErrInvalid
		}
		seen[item.Key] = true
		results[index] = DeleteBatchResult{DeleteBatchItem: item, State: "not_started"}
	}
	encoded, err := json.Marshal(results)
	if err != nil {
		return DeleteBatch{}, err
	}
	digest := sha256.Sum256(encoded)
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return DeleteBatch{}, err
	}
	defer tx.Rollback()
	bucketID, err := writableBatchBucket(ctx, tx, principal, bucket)
	if err != nil {
		return DeleteBatch{}, err
	}
	if err := lockTenant(ctx, tx, principal.tenant); err != nil {
		return DeleteBatch{}, err
	}
	epoch, err := guardBucketWriter(ctx, tx, bucketID, requestWriteEpoch(ctx), false)
	if err != nil {
		return DeleteBatch{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO object_delete_batches (tenant_id, bucket_id, credential_id, request_key, request_digest, items, write_epoch)
		VALUES (?, ?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE id = id`, principal.tenant, bucketID, principal.credential, key, digest[:], encoded, epoch); err != nil {
		return DeleteBatch{}, err
	}
	record, err := loadDeleteBatch(ctx, tx, principal, bucketID, bucket, key, false)
	if err != nil {
		return DeleteBatch{}, err
	}
	if !bytes.Equal(record.digest, digest[:]) {
		return DeleteBatch{}, ErrConflict
	}
	return record.DeleteBatch, tx.Commit()
}

func (s *Store) GetDeleteBatch(ctx context.Context, principal Principal, bucket, key string) (DeleteBatch, error) {
	if !slug.MatchString(key) {
		return DeleteBatch{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return DeleteBatch{}, err
	}
	defer tx.Rollback()
	bucketID, err := readableBatchBucket(ctx, tx, principal, bucket)
	if err != nil {
		return DeleteBatch{}, err
	}
	record, err := loadDeleteBatch(ctx, tx, principal, bucketID, bucket, key, false)
	if err != nil {
		return DeleteBatch{}, err
	}
	return record.DeleteBatch, tx.Commit()
}

func (s *Store) ExecuteDeleteBatch(ctx context.Context, principal Principal, bucket, key string) (DeleteBatch, error) {
	if !slug.MatchString(key) {
		return DeleteBatch{}, ErrInvalid
	}
	for {
		complete, err := s.executeDeleteItem(ctx, principal, bucket, key)
		if err != nil {
			return DeleteBatch{}, err
		}
		if complete {
			return s.GetDeleteBatch(ctx, principal, bucket, key)
		}
	}
}

func (s *Store) executeDeleteItem(ctx context.Context, principal Principal, bucket, key string) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	bucketID, err := writableBatchBucket(ctx, tx, principal, bucket)
	if err != nil {
		return false, err
	}
	if err := lockTenant(ctx, tx, principal.tenant); err != nil {
		return false, err
	}
	record, err := loadDeleteBatch(ctx, tx, principal, bucketID, bucket, key, true)
	if err != nil {
		return false, err
	}
	if record.nextItem == len(record.Items) {
		return true, tx.Commit()
	}
	if _, err := guardBucketWriter(ctx, tx, bucketID, record.epoch, true); err != nil {
		return false, err
	}
	if err := applyDeleteBatchItem(ctx, tx, principal, bucketID, &record.Items[record.nextItem]); err != nil {
		return false, err
	}
	encoded, err := json.Marshal(record.Items)
	if err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE object_delete_batches SET items = ?, next_item = ?, updated_at = UTC_TIMESTAMP(6)
		WHERE id = ?`, encoded, record.nextItem+1, record.ID); err != nil {
		return false, err
	}
	return record.nextItem+1 == len(record.Items), tx.Commit()
}

func writableBatchBucket(ctx context.Context, tx *sql.Tx, principal Principal, bucket string) (uint64, error) {
	bucketID, _, err := scopedBucket(ctx, tx, principal, bucket)
	if err != nil {
		return 0, err
	}
	return bucketID, authorizeWrite(ctx, tx, principal, bucketID, Write)
}

func readableBatchBucket(ctx context.Context, tx *sql.Tx, principal Principal, bucket string) (uint64, error) {
	bucketID, _, err := scopedBucket(ctx, tx, principal, bucket)
	if err == nil && !principal.CanWrite(bucketID) {
		err = ErrForbidden
	}
	return bucketID, err
}

func loadDeleteBatch(ctx context.Context, tx *sql.Tx, principal Principal, bucketID uint64, bucket, key string, lock bool) (deleteBatchRecord, error) {
	record := deleteBatchRecord{DeleteBatch: DeleteBatch{Key: key, Bucket: bucket, CredentialID: principal.credential}}
	var encoded []byte
	statement := `SELECT id, request_digest, items, next_item, created_at, updated_at, write_epoch FROM object_delete_batches
		WHERE tenant_id = ? AND bucket_id = ? AND credential_id = ? AND request_key = ?`
	if lock {
		statement += ` FOR UPDATE`
	}
	err := tx.QueryRowContext(ctx, statement, principal.tenant, bucketID, principal.credential, key).
		Scan(&record.ID, &record.digest, &encoded, &record.nextItem, &record.CreatedAt, &record.UpdatedAt, &record.epoch)
	if err != nil {
		return deleteBatchRecord{}, lookupError("read deletion batch", err)
	}
	if err := json.Unmarshal(encoded, &record.Items); err != nil {
		return deleteBatchRecord{}, err
	}
	switch record.nextItem {
	case 0:
		record.State = "prepared"
	case len(record.Items):
		record.State = "completed"
	default:
		record.State = "in_progress"
	}
	return record, nil
}

func applyDeleteBatchItem(ctx context.Context, tx *sql.Tx, principal Principal, bucketID uint64, item *DeleteBatchResult) error {
	head, err := loadObjectHead(ctx, tx, principal.tenant, bucketID, item.Key)
	var version Version
	if err == nil {
		err = checkCondition(head, &item.ExpectedVersion)
		if err == nil {
			version, err = deleteObjectVersion(ctx, tx, principal, head)
		}
	}
	switch {
	case err == nil:
		item.State, item.VersionID, item.Revision = "succeeded", version.ID, version.Revision
	case errors.Is(err, ErrNotFound):
		item.State, item.Reason = "failed", "NOT_FOUND"
	case errors.Is(err, ErrCondition):
		item.State, item.Reason = "failed", "VERSION_CONDITION_FAILED"
	default:
		return err
	}
	return nil
}
