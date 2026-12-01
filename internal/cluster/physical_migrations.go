package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"slices"

	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

func (c *Controller) RunPhysicalMigration(ctx context.Context, p metadata.Principal, bucket string, id uint64) (metadata.PhysicalMigration, error) {
	job, err := c.store.PhysicalMigration(ctx, p, bucket, id)
	if err != nil {
		return job, err
	}
	placements := map[uint64]metadata.PoolPlacement{}
	for _, plan := range job.Preview.Blocks {
		placements[plan.BlockID] = plan
	}
	for _, entry := range job.Preview.Versions {
		if entry.Excluded != "" || slices.Contains(job.Done, entry.ID) {
			continue
		}
		object, err := c.store.Object(ctx, p, bucket, entry.Key, entry.ID, true)
		if err != nil {
			return job, err
		}
		if err = c.copyPhysicalVersion(ctx, object, job.Preview.Pool.Name, placements); err != nil {
			return job, err
		}
		if err = c.store.PublishPhysicalVersion(ctx, p, bucket, job, object, placements); err != nil {
			return job, err
		}
		job.Done = append(job.Done, object.ID)
	}
	return job, nil
}

func (c *Controller) copyPhysicalVersion(ctx context.Context, obj metadata.Object, pool string, placements map[uint64]metadata.PoolPlacement) error {
	source, settle, err := c.openSpool(ctx, "pool-source-*")
	if err != nil {
		return err
	}
	defer settle()
	whole := sha256.New()
	for _, part := range obj.Blocks {
		candidates, err := c.store.ReplicaCandidates(ctx, part.ID)
		if err != nil {
			return err
		}
		original := slices.DeleteFunc(slices.Clone(candidates), func(r metadata.Replica) bool {
			if obj.PhysicalPool != "" {
				return r.Pool != obj.PhysicalPool
			}
			return r.Medium == "cold"
		})
		if err = c.fetchVerified(ctx, part.Block, original, source); err != nil {
			return err
		}
		path := placements[part.ID]
		if len(path.Nodes) == 0 {
			return metadata.ErrPoolPlanBlocked
		}
		for index, id := range path.Nodes {
			at := slices.IndexFunc(candidates, func(r metadata.Replica) bool { return r.Node.ID == id && r.Pool == pool && r.Node.State == "active" })
			if at < 0 {
				return metadata.ErrPoolPlanBlocked
			}
			r := candidates[at]
			if err = c.writePoolReplica(ctx, part.Block, r, source, pool); err != nil {
				return err
			}
			client, err := c.client(r.Node)
			if err != nil {
				return err
			}
			body, err := client.Read(ctx, part.Blob, part.Size)
			if err != nil {
				return err
			}
			var target io.Writer = io.Discard
			if index == 0 {
				target = whole
			}
			digest, err := copyChecked(target, body, part.Size)
			if err = errors.Join(err, body.Close()); err != nil {
				return err
			}
			if digest != part.Blob.Digest {
				return node.ErrChecksum
			}
		}
	}
	if obj.SHA256 == nil || hex.EncodeToString(whole.Sum(nil)) != *obj.SHA256 {
		return node.ErrChecksum
	}
	return nil
}
