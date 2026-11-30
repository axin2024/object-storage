package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

type tierVolumes struct {
	cold *os.Root
	hot  *os.Root
}

func (c *Controller) OpenTiers(cold, hot string) (func(), error) {
	if cold == "" && hot == "" {
		return func() {}, nil
	}
	if cold == "" || hot == "" {
		return nil, fmt.Errorf("tiering requires cold and restore directories")
	}
	for _, dir := range []string{cold, hot} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	coldRoot, err := os.OpenRoot(cold)
	if err != nil {
		return nil, err
	}
	hotRoot, err := os.OpenRoot(hot)
	if err != nil {
		coldRoot.Close()
		return nil, err
	}
	close := func() { hotRoot.Close(); coldRoot.Close() }
	a, err := coldRoot.Stat(".")
	if err != nil {
		close()
		return nil, err
	}
	b, err := hotRoot.Stat(".")
	if err != nil {
		close()
		return nil, err
	}
	if os.SameFile(a, b) {
		close()
		return nil, fmt.Errorf("cold and restore directories must be distinct")
	}
	c.tiers = &tierVolumes{cold: coldRoot, hot: hotRoot}
	return close, nil
}

func (c *Controller) TierEnabled() bool { return c.tiers != nil }

func (c *Controller) StreamTierObject(ctx context.Context, object metadata.Object, start, length int64, target io.Writer, begin func()) error {
	if object.Tier.Layer != "cold" {
		return c.StreamObject(ctx, object, start, length, target, begin)
	}
	restored := object.Tier.Restore
	if restored == nil || restored.Status != "complete" || restored.Location == nil {
		return metadata.ErrTierRestore
	}
	if c.tiers == nil {
		return metadata.ErrTierUnavailable
	}
	file, err := openVerifiedTierFile(ctx, c.tiers.hot, *restored.Location, object.Version)
	if err != nil {
		return errors.Join(metadata.ErrTierUnavailable, err)
	}
	defer file.Close()
	begin()
	_, err = io.Copy(target, io.NewSectionReader(file, start, length))
	return err
}

func openVerifiedTierFile(ctx context.Context, root *os.Root, name string, version metadata.Version) (*os.File, error) {
	if !validTierFileName(name) {
		return nil, metadata.ErrInvalid
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != version.Bytes {
		file.Close()
		return nil, errors.Join(node.ErrLength, err)
	}
	digest, err := copyChecked(io.Discard, tierReadContext{ctx, file}, version.Bytes)
	if err == nil && (version.SHA256 == nil || hex.EncodeToString(digest[:]) != *version.SHA256) {
		err = node.ErrChecksum
	}
	if err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

func validTierFileName(name string) bool {
	decoded, err := hex.DecodeString(name)
	return err == nil && len(decoded) == 16
}

type tierReadContext struct {
	context.Context
	io.Reader
}

func (reader tierReadContext) Read(data []byte) (int, error) {
	if err := reader.Context.Err(); err != nil {
		return 0, err
	}
	return reader.Reader.Read(data)
}

func (c *Controller) ProcessTierJob(ctx context.Context, lease time.Duration) (bool, error) {
	if c.tiers == nil {
		return false, metadata.ErrTierUnavailable
	}
	job, err := c.store.ClaimTierJob(ctx, lease)
	if errors.Is(err, metadata.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	attempt, cancel := context.WithTimeout(ctx, lease-time.Second)
	defer cancel()
	object, err := c.store.TierSource(attempt, job)
	if errors.Is(err, metadata.ErrNotFound) {
		// Finalize against the current version row to record retirement.
		name := metadata.NewTierLocation()
		_, err = c.store.FinishTierJob(ctx, job, name)
		return true, err
	}
	if err != nil {
		return true, errors.Join(err, c.store.RetryTierJob(ctx, job, "source_unavailable"))
	}
	name, root, err := c.copyTierCandidate(attempt, job, object)
	if err != nil {
		return true, errors.Join(err, c.store.RetryTierJob(ctx, job, "copy_or_verification_failed"))
	}
	published, err := c.store.FinishTierJob(ctx, job, name)
	if err == nil && !published && root != nil {
		err = root.Remove(name)
	}
	return true, err
}

func (c *Controller) copyTierCandidate(ctx context.Context, job metadata.TierJob, object metadata.Object) (string, *os.Root, error) {
	if job.Kind == "migration" && job.Target == "hot" {
		// Permanent hot locations are the existing verified block manifests.
		hash := sha256.New()
		if err := c.StreamObject(ctx, object, 0, object.Bytes, hash, nil); err != nil {
			return "", nil, err
		}
		if object.SHA256 == nil || hex.EncodeToString(hash.Sum(nil)) != *object.SHA256 {
			return "", nil, node.ErrChecksum
		}
		return "", nil, nil
	}
	root := c.tiers.cold
	if job.Kind == "restore" {
		root = c.tiers.hot
	}
	name := metadata.NewTierLocation()
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", nil, err
	}
	if job.Kind == "restore" {
		source, readErr := openVerifiedTierFile(ctx, c.tiers.cold, object.Tier.Location, object.Version)
		if readErr == nil {
			_, readErr = io.Copy(file, tierReadContext{ctx, io.NewSectionReader(source, 0, object.Bytes)})
			source.Close()
		}
		err = readErr
	} else {
		err = c.StreamObject(ctx, object, 0, object.Bytes, file, nil)
	}
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err == nil {
		var verified *os.File
		verified, err = openVerifiedTierFile(ctx, root, name, object.Version)
		if err == nil {
			err = verified.Close()
		}
	}
	if err != nil {
		return "", nil, errors.Join(err, root.Remove(name))
	}
	return name, root, nil
}

func (c *Controller) CollectTierFiles(ctx context.Context) error {
	if c.tiers == nil {
		return metadata.ErrTierUnavailable
	}
	for _, volume := range []struct {
		root *os.Root
		hot  bool
	}{{c.tiers.cold, false}, {c.tiers.hot, true}} {
		directory, err := volume.root.Open(".")
		if err != nil {
			return err
		}
		err = c.collectTierVolume(ctx, volume.root, directory, volume.hot)
		if closeErr := directory.Close(); err != nil || closeErr != nil {
			return errors.Join(err, closeErr)
		}
	}
	return nil
}

func (c *Controller) collectTierVolume(ctx context.Context, root *os.Root, dir *os.File, hot bool) error {
	// A candidate is eligible only after every supported job lease and any
	// in-flight gateway request can have elapsed.
	cutoff := time.Now().Add(-2 * time.Hour)
	for {
		entries, err := dir.ReadDir(256)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := entry.Name()
			if entry.IsDir() || !validTierFileName(name) || filepath.Base(name) != name {
				continue
			}
			info, err := entry.Info()
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			if info.ModTime().After(cutoff) {
				continue
			}
			keep, err := c.store.KeepTierFile(ctx, name, hot)
			if err != nil {
				return err
			}
			if !keep {
				if err := root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
		}
	}
}
