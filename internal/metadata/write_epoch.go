package metadata

import (
	"context"
	"database/sql"
	"errors"
)

type writeEpochKey struct{}

func WithWriteEpoch(ctx context.Context, epoch uint64) context.Context {
	return context.WithValue(ctx, writeEpochKey{}, epoch)
}

func requestWriteEpoch(ctx context.Context) uint64 {
	epoch, _ := ctx.Value(writeEpochKey{}).(uint64)
	return epoch
}

// The timeline lock serializes version publication and write admission with
// pairing and the durable write fence. A previously issued upload or delete
// batch keeps its original epoch even when a client retries elsewhere.
func guardBucketWriter(ctx context.Context, tx *sql.Tx, bucket, expected uint64, priorSession bool) (uint64, error) {
	if err := lockReplicationTimeline(ctx, tx, bucket); err != nil {
		return 0, err
	}
	var epoch uint64
	var role string
	err := tx.QueryRowContext(ctx, "SELECT role,write_epoch FROM storage_replication_rules WHERE bucket_id=?", bucket).Scan(&role, &epoch)
	if errors.Is(err, sql.ErrNoRows) {
		if expected != 0 {
			return 0, ErrWriteEpoch
		}
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if role != "primary" || (expected != epoch && !(priorSession && expected == 0 && epoch == 1)) {
		return 0, ErrWriteEpoch
	}
	return epoch, nil
}
