package cluster

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

var ErrNoReadableReplica = errors.New("no readable replica for a manifest block")

// StreamObject exposes each extent only after verifying its entire source block.
// The first extent is verified before startResponse writes HTTP headers.
func (c *Controller) StreamObject(ctx context.Context, object metadata.Object, start, length int64, target io.Writer, startResponse func()) error {
	if start < 0 || length < 0 || start > object.Bytes || length > object.Bytes-start {
		return metadata.ErrInvalid
	}
	file, settle, err := c.openSpool(ctx, "read-*")
	if err != nil {
		return fmt.Errorf("stage object read: %w", err)
	}
	defer settle()
	for _, block := range object.Blocks {
		from := max(start, block.Offset)
		to := min(start+length, block.Offset+block.Size)
		if from >= to && object.Bytes != 0 {
			continue
		}
		candidates, err := c.store.ReplicaCandidates(ctx, block.ID)
		if err != nil {
			return err
		}
		candidates = slices.DeleteFunc(candidates, func(r metadata.Replica) bool {
			if object.PhysicalPool != "" {
				return r.Pool != object.PhysicalPool
			}
			return r.Medium == "cold"
		})
		slices.SortStableFunc(candidates, func(a, b metadata.Replica) int {
			if a.State == b.State || (a.State != "healthy" && b.State != "healthy") {
				return 0
			}
			if a.State == "healthy" {
				return -1
			}
			return 1
		})
		if err := c.fetchVerified(ctx, block.Block, candidates, file); err != nil {
			return err
		}
		if startResponse != nil {
			startResponse()
			startResponse = nil
		}
		if _, err := io.Copy(target, io.NewSectionReader(file, from-block.Offset, to-from)); err != nil {
			return fmt.Errorf("write verified object extent: %w", err)
		}
	}
	if startResponse != nil {
		return errors.New("object read has no manifest extent")
	}
	return nil
}

func (c *Controller) Complete(ctx context.Context, principal metadata.Principal, upload string, request metadata.CompletionRequest) (metadata.Version, error) {
	plan, err := c.store.PlanCompletion(ctx, principal, upload, request)
	if err != nil {
		return metadata.Version{}, err
	}
	if plan.Published != nil {
		return *plan.Published, nil
	}
	file, settle, err := c.openSpool(ctx, "complete-*")
	if err != nil {
		return metadata.Version{}, err
	}
	defer settle()
	hash := sha256.New()
	for _, block := range plan.Blocks {
		candidates, err := c.store.ReplicaCandidates(ctx, block.ID)
		if err != nil {
			return metadata.Version{}, err
		}
		readable := make([]metadata.Replica, 0, plan.Quorum)
		var failures error
		for _, replica := range candidates {
			if replica.Medium != "cold" && candidateReadable(replica) && replica.Node.State == "active" {
				if err := c.checkReplica(ctx, block, replica); err != nil {
					failures = errors.Join(failures, err)
				} else {
					readable = append(readable, replica)
				}
			}
		}
		if len(readable) < plan.Quorum {
			return metadata.Version{}, errors.Join(metadata.ErrQuorum, failures)
		}
		if err := c.fetchVerified(ctx, block, readable, file); err != nil {
			return metadata.Version{}, errors.Join(metadata.ErrQuorum, err)
		}
		if _, err := io.Copy(hash, io.NewSectionReader(file, 0, block.Size)); err != nil {
			return metadata.Version{}, fmt.Errorf("hash staged object bytes: %w", err)
		}
	}
	return c.store.PublishCompletion(ctx, principal, plan, [32]byte(hash.Sum(nil)))
}

func candidateReadable(replica metadata.Replica) bool {
	return replica.State == "healthy" || replica.State == "corrupt" || replica.State == "unreachable"
}

// fetchVerified fills a reusable, private file with one complete verified block.
func (c *Controller) fetchVerified(ctx context.Context, block metadata.Block, replicas []metadata.Replica, file *os.File) error {
	var failures error
	for _, replica := range replicas {
		if !candidateReadable(replica) {
			continue
		}
		client, err := c.client(replica.Node)
		if err == nil {
			var body io.ReadCloser
			body, err = client.Read(ctx, block.Blob, block.Size)
			if err == nil {
				destination := &blockSink{file: file}
				var digest [32]byte
				digest, err = copyChecked(destination, body, block.Size)
				body.Close()
				if destination.err != nil {
					return fmt.Errorf("stage verified block: %w", destination.err)
				}
				if err == nil && digest != block.Blob.Digest {
					err = node.ErrChecksum
				}
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			return nil
		}
		failures = errors.Join(failures, err, c.observeReplica(ctx, block, replica, err))
	}
	return errors.Join(ErrNoReadableReplica, failures)
}

type blockSink struct {
	file   *os.File
	offset int64
	err    error
}

func (sink *blockSink) Write(data []byte) (int, error) {
	n, err := sink.file.WriteAt(data, sink.offset)
	sink.offset += int64(n)
	sink.err = err
	return n, err
}
