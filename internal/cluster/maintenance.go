package cluster

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

func (c *Controller) CheckNext(ctx context.Context) (metadata.CheckResult, bool, error) {
	claim, ok, err := c.store.ClaimCheck(ctx)
	if err != nil || !ok {
		return metadata.CheckResult{}, false, err
	}
	status, err := c.reconcileBlock(ctx, claim.Block, claim.Target)
	if err != nil {
		return metadata.CheckResult{}, true, err
	}
	result, err := c.store.FinishCheck(ctx, claim, status.healthy, status.readable, status.mismatches)
	return result, true, err
}

type reconciliation struct {
	healthy    int
	readable   bool
	mismatches []string
}

func (c *Controller) reconcileBlock(ctx context.Context, block metadata.Block, target int) (reconciliation, error) {
	var status reconciliation
	if target == 0 {
		return status, nil
	}
	candidates, err := c.store.ReplicaCandidates(ctx, block.ID)
	if err != nil {
		return status, err
	}
	var readable []metadata.Replica
	for _, candidate := range candidates {
		if !candidateReadable(candidate) {
			continue
		}
		failure, observation := c.verifyReplica(ctx, block, candidate)
		if observation != nil {
			return status, observation
		}
		if failure == nil {
			readable = append(readable, candidate)
			if candidate.Node.State == "active" {
				status.healthy++
			}
		}
		var mismatch *node.ChecksumMismatch
		if errors.As(failure, &mismatch) {
			status.mismatches = append(status.mismatches, hex.EncodeToString(mismatch.Actual[:]))
		}
	}
	slices.Sort(status.mismatches)
	status.mismatches = slices.Compact(status.mismatches)
	if err := ctx.Err(); err != nil {
		return status, err
	}
	status.readable = len(readable) != 0
	if status.healthy >= target || !status.readable {
		return status, nil
	}
	file, settle, err := c.openSpool(ctx, "repair-*")
	if err != nil {
		return status, fmt.Errorf("stage repair source: %w", err)
	}
	defer settle()
	if err := c.fetchVerified(ctx, block, readable, file); err != nil {
		if errors.Is(err, ErrNoReadableReplica) {
			status.healthy, status.readable = 0, false
			return status, nil
		}
		return status, err
	}
	count, err := c.place(ctx, block, target, file)
	if ctx.Err() != nil {
		return status, errors.Join(err, ctx.Err())
	}
	status.healthy = count
	return status, nil
}

func (c *Controller) CollectNext(ctx context.Context, grace time.Duration) (bool, error) {
	block, ok, err := c.store.ClaimCollection(ctx, grace)
	if err != nil || !ok {
		return false, err
	}
	nodes, err := c.store.ReplicaNodes(ctx, block.ID)
	if err != nil {
		return true, err
	}
	var failures error
	for _, nodeID := range nodes {
		_, err := c.removeReplica(ctx, block, nodeID, false)
		failures = errors.Join(failures, err)
	}
	return true, errors.Join(failures, c.store.FinishCollection(ctx, block.ID))
}

func (c *Controller) DrainNext(ctx context.Context) (metadata.DrainStatus, bool, error) {
	claim, ok, err := c.store.ClaimDrain(ctx)
	if err != nil || !ok {
		return metadata.DrainStatus{}, false, err
	}
	var progressed bool
	if claim.Block.ID != 0 {
		var status reconciliation
		status, err = c.reconcileBlock(ctx, claim.Block, claim.Target)
		if err == nil && status.healthy >= claim.Target {
			progressed, err = c.removeReplica(ctx, claim.Block, claim.NodeID, true)
		}
	}
	settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	status, settled := c.store.FinishDrain(settle, claim, progressed)
	return status, true, errors.Join(err, settled)
}

func (c *Controller) removeReplica(ctx context.Context, block metadata.Block, nodeID uint64, drain bool) (bool, error) {
	lease, ok, err := c.store.ClaimRemoval(ctx, block.ID, nodeID, drain)
	if err != nil || !ok {
		return false, err
	}
	client, err := c.client(lease.Node)
	if err == nil {
		err = client.Delete(ctx, block.Blob)
	}
	if err != nil {
		return false, err
	}
	settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return true, c.store.FinishRemoval(settle, lease)
}
