package cluster

import (
	"context"
	"crypto/sha256"

	"github.com/axin2024/object-storage/internal/metadata"
)

func (c *Controller) RunPrefixRecovery(ctx context.Context, p metadata.Principal, bucket string, id uint64) (metadata.PrefixRecovery, error) {
	job, err := c.store.PrefixRecovery(ctx, p, bucket, id)
	if err != nil {
		return job, err
	}
	if !job.Approved {
		return job, metadata.ErrForbidden
	}
	for _, item := range job.Items {
		if item.Status != "pending" {
			continue
		}
		obj, err := c.store.Object(ctx, p, bucket, item.Key, item.SourceID, true)
		if err != nil {
			return job, err
		}
		if !p.CanWrite(obj.BucketID) {
			return job, metadata.ErrForbidden
		}
		hash := sha256.New()
		if err = c.StreamObject(ctx, obj, 0, obj.Bytes, hash, nil); err != nil {
			return job, err
		}
		if err = c.store.CommitRecoveredVersion(ctx, p, bucket, id, obj.ID, [32]byte(hash.Sum(nil))); err != nil {
			return job, err
		}
	}
	return c.store.PrefixRecovery(ctx, p, bucket, id)
}
