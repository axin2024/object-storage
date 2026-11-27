package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"

	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

func (c *Controller) PutReplicaPart(ctx context.Context, request metadata.ReplicaRequest, size int64, body io.Reader) error {
	if size < 0 || size > node.MaxBlobSize {
		return metadata.ErrInvalid
	}
	file, settle, err := c.openSpool(ctx, "replica-part-*")
	if err != nil {
		return err
	}
	defer settle()
	digest, err := copyChecked(file, body, size)
	if err != nil {
		return err
	}
	if hex.EncodeToString(digest[:]) != request.Digest {
		return node.ErrChecksum
	}
	stage, err := c.store.StageReplicaPart(ctx, request, size)
	if err != nil || stage.Confirmed {
		return err
	}
	count, err := c.place(ctx, stage.Block, stage.Replicas, file)
	if count < stage.Quorum {
		return errors.Join(metadata.ErrQuorum, err)
	}
	return c.store.ConfirmReplicaPart(ctx, request, stage.ID)
}

func (c *Controller) CopyReplicaVersion(ctx context.Context, request metadata.ReplicaRequest) (metadata.ReplicaReceipt, error) {
	plan, err := c.store.ReplicaVerification(ctx, request)
	if err != nil {
		return metadata.ReplicaReceipt{}, err
	}
	var checksum *string
	if len(plan.Blocks) > 0 {
		actual, err := c.VerifyReplicaBlocks(ctx, plan.Blocks)
		if err != nil {
			return metadata.ReplicaReceipt{}, err
		}
		checksum = &actual
	}
	return c.store.PublishReplicaVersion(ctx, request, checksum)
}

func (c *Controller) VerifyReplicaBlocks(ctx context.Context, blocks []metadata.Block) (string, error) {
	file, settle, err := c.openSpool(ctx, "replica-verify-*")
	if err != nil {
		return "", err
	}
	defer settle()
	hash := sha256.New()
	for _, block := range blocks {
		if err := c.stageVerifiedBlock(ctx, block, file); err != nil {
			return "", err
		}
		if _, err := io.Copy(hash, io.NewSectionReader(file, 0, block.Size)); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

// WithReplicaPart makes a bounded, fully verified reader available for a single transfer.
func (c *Controller) WithReplicaPart(ctx context.Context, block metadata.Block, send func(io.Reader) error) error {
	file, settle, err := c.openSpool(ctx, "replica-export-*")
	if err != nil {
		return err
	}
	defer settle()
	if err := c.stageVerifiedBlock(ctx, block, file); err != nil {
		return err
	}
	return send(io.NewSectionReader(file, 0, block.Size))
}

func (c *Controller) stageVerifiedBlock(ctx context.Context, block metadata.Block, file *os.File) error {
	candidates, err := c.store.ReplicaCandidates(ctx, block.ID)
	if err != nil {
		return err
	}
	return c.fetchVerified(ctx, block, candidates, file)
}
