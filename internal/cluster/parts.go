package cluster

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

type Controller struct {
	store *metadata.Store
	key   [32]byte
	spool string
	slots chan struct{}
	tiers *tierVolumes
}

func New(store *metadata.Store, keyText, spool string, slots int) (*Controller, error) {
	if slots < 1 || slots > 1024 {
		return nil, errors.New("spool requires between 1 and 1024 concurrent slots")
	}
	key, err := clusterKey(keyText)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(spool, 0o700); err != nil {
		return nil, fmt.Errorf("create private staging directory: %w", err)
	}
	return &Controller{store: store, key: key, spool: spool, slots: make(chan struct{}, slots)}, nil
}

func (c *Controller) openSpool(ctx context.Context, prefix string) (*os.File, func(), error) {
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	file, err := os.CreateTemp(c.spool, prefix)
	if err != nil {
		<-c.slots
		return nil, nil, err
	}
	return file, func() {
		file.Close()
		os.Remove(file.Name())
		<-c.slots
	}, nil
}

func NodeToken(keyText, name string) (string, error) {
	key, err := clusterKey(keyText)
	if err != nil {
		return "", err
	}
	if name == "" || strings.ContainsAny(name, "\r\n") {
		return "", metadata.ErrInvalid
	}
	return nodeToken(key, name), nil
}

func clusterKey(keyText string) ([32]byte, error) {
	var key [32]byte
	if len(keyText) != 2*len(key) {
		return key, errors.New("cluster key must contain 64 hexadecimal characters")
	}
	if _, err := hex.Decode(key[:], []byte(keyText)); err != nil {
		return [32]byte{}, errors.New("cluster key must contain 64 hexadecimal characters")
	}
	return key, nil
}

func nodeToken(key [32]byte, name string) string {
	mac := hmac.New(sha256.New, key[:])
	mac.Write([]byte("object-storage node token v1\n" + name))
	return hex.EncodeToString(mac.Sum(nil))
}

type PartInput struct {
	Number  int
	Size    int64
	Digest  *[32]byte
	Replace *uint64
}

func (c *Controller) PutPart(ctx context.Context, principal metadata.Principal, uploadKey string, input PartInput, body io.Reader) (metadata.Part, error) {
	if input.Number < 1 || input.Number > 10000 || input.Size < 0 || input.Size > node.MaxBlobSize {
		return metadata.Part{}, metadata.ErrInvalid
	}
	upload, err := c.store.GetUpload(ctx, principal, uploadKey)
	if err != nil {
		return metadata.Part{}, err
	}
	if !principal.CanWrite(upload.BucketID) {
		return metadata.Part{}, metadata.ErrForbidden
	}
	if upload.Expired {
		return metadata.Part{}, metadata.ErrUploadExpired
	}
	if upload.State != "open" {
		return metadata.Part{}, metadata.ErrUploadClosed
	}
	file, settle, err := c.openSpool(ctx, "part-*")
	if err != nil {
		return metadata.Part{}, fmt.Errorf("stage part body: %w", err)
	}
	defer settle()
	digest, err := copyChecked(file, body, input.Size)
	if err != nil {
		return metadata.Part{}, err
	}
	if input.Digest != nil && *input.Digest != digest {
		return metadata.Part{}, node.ErrChecksum
	}
	stage, err := c.store.StagePart(ctx, principal, uploadKey, input.Number, digest, input.Size, input.Replace)
	if err != nil {
		return metadata.Part{}, err
	}
	if stage.Receipt != nil {
		return *stage.Receipt, nil
	}
	count, err := c.place(ctx, stage.Block, stage.Replicas, file)
	if count < stage.Quorum {
		return metadata.Part{}, errors.Join(metadata.ErrQuorum, err)
	}
	return c.store.ConfirmPart(ctx, principal, stage)
}

func copyChecked(destination io.Writer, source io.Reader, size int64) ([32]byte, error) {
	hash := sha256.New()
	written, err := io.Copy(io.MultiWriter(destination, hash), io.LimitReader(source, size+1))
	if err != nil {
		return [32]byte{}, fmt.Errorf("transfer block bytes: %w", err)
	}
	if written != size {
		return [32]byte{}, node.ErrLength
	}
	return [32]byte(hash.Sum(nil)), nil
}

func (c *Controller) client(n metadata.Node) (*node.Client, error) {
	return node.NewClient(n.Endpoint, nodeToken(c.key, n.Name))
}

// place keeps verified copies and prefers an unused failure zone for a new copy.
// A lease fences the physical reservation and acknowledgement for every node.
func (c *Controller) place(ctx context.Context, block metadata.Block, desired int, body io.ReaderAt) (int, error) {
	candidates, err := c.store.ReplicaCandidates(ctx, block.ID)
	if err != nil {
		return 0, err
	}
	candidates = slices.DeleteFunc(candidates, func(r metadata.Replica) bool { return r.Medium == "cold" })
	slices.SortFunc(candidates, func(a, b metadata.Replica) int {
		return strings.Compare(placementScore(block, b.Node.Name), placementScore(block, a.Node.Name))
	})
	verified := make(map[uint64]bool)
	zones := make(map[string]bool)
	var failures error
	for _, candidate := range candidates {
		switch candidate.State {
		case "healthy", "corrupt", "unreachable":
			if err := c.checkReplica(ctx, block, candidate); err != nil {
				failures = errors.Join(failures, err)
			} else if candidate.Node.State == "active" {
				verified[candidate.Node.ID] = true
				zones[candidate.Node.Zone] = true
			}
		}
	}
	for len(verified) < desired {
		selected := -1
		for i, candidate := range candidates {
			if candidate.Node.ID == 0 || verified[candidate.Node.ID] || candidate.Node.State != "active" {
				continue
			}
			if selected < 0 || !zones[candidate.Node.Zone] {
				selected = i
			}
			if !zones[candidate.Node.Zone] {
				break
			}
		}
		if selected < 0 || ctx.Err() != nil {
			break
		}
		candidate := candidates[selected]
		candidates[selected].Node.ID = 0
		if err := c.writeReplica(ctx, block, candidate, body); err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		verified[candidate.Node.ID] = true
		zones[candidate.Node.Zone] = true
	}
	return len(verified), errors.Join(failures, ctx.Err())
}

func placementScore(block metadata.Block, name string) string {
	hash := sha256.New()
	hash.Write(block.Blob.Digest[:])
	hash.Write([]byte(name))
	return string(hash.Sum(nil))
}

func (c *Controller) checkReplica(ctx context.Context, block metadata.Block, replica metadata.Replica) error {
	verified, observed := c.verifyReplica(ctx, block, replica)
	return errors.Join(verified, observed)
}

func (c *Controller) verifyReplica(ctx context.Context, block metadata.Block, replica metadata.Replica) (error, error) {
	client, err := c.client(replica.Node)
	if err == nil {
		err = client.Verify(ctx, block.Blob, block.Size)
	}
	if ctx.Err() != nil {
		return ctx.Err(), nil
	}
	return err, c.observeReplica(ctx, block, replica, err)
}

func (c *Controller) observeReplica(ctx context.Context, block metadata.Block, replica metadata.Replica, failure error) error {
	state := replicaState(failure)
	if err := c.store.ObserveReplica(ctx, block.ID, replica, state); err != nil {
		return err
	}
	if state != "healthy" {
		return c.store.ScheduleCheck(ctx, block.ID)
	}
	if replica.Node.LastSeen == nil || time.Since(*replica.Node.LastSeen) >= time.Minute {
		return c.store.TouchNode(ctx, replica.Node.ID)
	}
	return nil
}

func (c *Controller) writeReplica(ctx context.Context, block metadata.Block, replica metadata.Replica, body io.ReaderAt) error {
	return c.writePoolReplica(ctx, block, replica, body, "")
}

func (c *Controller) writePoolReplica(ctx context.Context, block metadata.Block, replica metadata.Replica, body io.ReaderAt, pool string) error {
	client, err := c.client(replica.Node)
	if err != nil {
		return err
	}
	lease, err := c.store.ClaimPoolReplica(ctx, block.ID, replica.Node.ID, pool)
	if err != nil {
		return err
	}
	if lease.Existing {
		replica.Attempt = lease.Attempt
		return c.checkReplica(ctx, block, replica)
	}
	source := io.NewSectionReader(body, 0, block.Size)
	if err = client.Put(ctx, block.Blob, block.Size, source); err == nil {
		err = client.Verify(ctx, block.Blob, block.Size)
	}
	settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if finishErr := c.store.FinishReplica(settle, lease, replicaState(err)); finishErr != nil {
		return errors.Join(err, finishErr)
	}
	if err == nil && (replica.Node.LastSeen == nil || time.Since(*replica.Node.LastSeen) >= time.Minute) {
		return c.store.TouchNode(settle, replica.Node.ID)
	}
	return err
}

func replicaState(err error) string {
	switch {
	case err == nil:
		return "healthy"
	case errors.Is(err, node.ErrChecksum), errors.Is(err, node.ErrLength), errors.Is(err, node.ErrRetiredBlob), errors.Is(err, fs.ErrNotExist):
		return "corrupt"
	default:
		return "unreachable"
	}
}
