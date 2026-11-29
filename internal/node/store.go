package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"runtime"
	"sync"
)

const MaxBlobSize int64 = 128 << 20

var (
	ErrInvalidBlob = errors.New("invalid blob identity")
	ErrLength      = errors.New("blob length mismatch")
	ErrChecksum    = errors.New("blob checksum mismatch")
	ErrRetiredBlob = errors.New("blob generation was removed")
)

// ChecksumMismatch carries the digest of a fully read replica.
type ChecksumMismatch struct {
	Actual [sha256.Size]byte
}

func (*ChecksumMismatch) Error() string { return ErrChecksum.Error() }

func (*ChecksumMismatch) Unwrap() error { return ErrChecksum }

// Blob identifies a tenant-local block and the generation that owns its bytes.
// A delayed delete for an older generation cannot remove a re-created block.
type Blob struct {
	Tenant     uint64
	Digest     [sha256.Size]byte
	Generation uint64
}

type Store struct {
	root  *os.Root
	locks [256]sync.RWMutex
}

func Open(directory string) (*Store, error) {
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, fmt.Errorf("create storage directory: %w", err)
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, fmt.Errorf("open storage directory: %w", err)
	}
	return &Store{root: root}, nil
}

func (s *Store) Close() error { return s.root.Close() }

func (b Blob) fileName() (string, error) {
	if b.Tenant == 0 || b.Generation == 0 {
		return "", ErrInvalidBlob
	}
	digest := hex.EncodeToString(b.Digest[:])
	return fmt.Sprintf("blocks/%d/%s/%s-%d", b.Tenant, digest[:2], digest, b.Generation), nil
}

// Put publishes only a complete, verified stream. A retry can repair a
// corrupted copy, but an invalid stream cannot replace its destination.
func (s *Store) Put(ctx context.Context, blob Blob, size int64, input io.Reader) error {
	name, err := blob.fileName()
	if err != nil {
		return err
	}
	if size < 0 || size > MaxBlobSize {
		return ErrLength
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	directory := path.Dir(name)
	if err := s.root.MkdirAll(directory, 0o700); err != nil {
		return fmt.Errorf("create blob shard: %w", err)
	}
	var nonce [16]byte
	rand.Read(nonce[:])
	staging := path.Join(directory, ".upload-"+hex.EncodeToString(nonce[:]))
	file, err := s.root.OpenFile(staging, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("open staging blob: %w", err)
	}
	defer s.root.Remove(staging)

	hash := sha256.New()
	written, err := io.Copy(io.MultiWriter(file, hash), io.LimitReader(contextReader{ctx, input}, size+1))
	if err == nil {
		switch {
		case written != size:
			err = ErrLength
		case [sha256.Size]byte(hash.Sum(nil)) != blob.Digest:
			err = ErrChecksum
		default:
			err = file.Sync()
		}
	}
	if err := errors.Join(err, file.Close()); err != nil {
		return fmt.Errorf("stage blob: %w", err)
	}

	lock := &s.locks[blob.Digest[0]]
	lock.Lock()
	defer lock.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.checkGeneration(name); err != nil {
		return err
	}
	if err := s.root.Rename(staging, name); err != nil {
		return fmt.Errorf("publish verified blob: %w", err)
	}
	// Acknowledgement includes the directory entries for a newly created shard.
	return s.syncAncestry(directory)
}

// Read opens a stable immutable snapshot; closing it releases the read lock.
func (s *Store) Read(blob Blob) (io.ReadCloser, int64, error) {
	name, err := blob.fileName()
	if err != nil {
		return nil, 0, err
	}
	lock := &s.locks[blob.Digest[0]]
	lock.RLock()
	if err := s.checkGeneration(name); err != nil {
		lock.RUnlock()
		if errors.Is(err, ErrRetiredBlob) {
			err = fs.ErrNotExist
		}
		return nil, 0, err
	}
	file, err := s.root.Open(name)
	if err != nil {
		lock.RUnlock()
		return nil, 0, err
	}
	result := &lockedFile{File: file, unlock: lock.RUnlock}
	stat, err := file.Stat()
	if err != nil {
		return nil, 0, errors.Join(err, result.Close())
	}
	if !stat.Mode().IsRegular() || stat.Size() > MaxBlobSize {
		return nil, 0, errors.Join(ErrChecksum, result.Close())
	}
	return result, stat.Size(), nil
}

func (s *Store) Verify(ctx context.Context, blob Blob) (int64, error) {
	file, size, err := s.Read(blob)
	if err != nil {
		return 0, err
	}
	hash := sha256.New()
	written, err := io.Copy(hash, io.LimitReader(contextReader{ctx, file}, size+1))
	if err := errors.Join(err, file.Close()); err != nil {
		return 0, fmt.Errorf("hash stored blob: %w", err)
	}
	if written != size {
		return 0, ErrChecksum
	}
	if actual := [sha256.Size]byte(hash.Sum(nil)); actual != blob.Digest {
		return 0, &ChecksumMismatch{Actual: actual}
	}
	return size, nil
}

func (s *Store) Delete(blob Blob) error {
	name, err := blob.fileName()
	if err != nil {
		return err
	}
	lock := &s.locks[blob.Digest[0]]
	lock.Lock()
	defer lock.Unlock()
	directory := path.Dir(name)
	if err := s.root.MkdirAll(directory, 0o700); err != nil {
		return fmt.Errorf("create removal marker shard: %w", err)
	}
	marker, err := s.root.OpenFile(name+".removed", os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("record removed blob generation: %w", err)
	}
	if err := errors.Join(marker.Sync(), marker.Close(), s.syncAncestry(directory)); err != nil {
		return fmt.Errorf("persist removed blob generation: %w", err)
	}
	if err := s.root.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("delete blob: %w", err)
	}
	return s.syncDirectory(directory)
}

func (s *Store) checkGeneration(name string) error {
	_, err := s.root.Stat(name + ".removed")
	switch {
	case err == nil:
		return ErrRetiredBlob
	case errors.Is(err, fs.ErrNotExist):
		return nil
	default:
		return fmt.Errorf("read blob generation marker: %w", err)
	}
}

func (s *Store) syncAncestry(directory string) error {
	for folder := directory; ; folder = path.Dir(folder) {
		if err := s.syncDirectory(folder); err != nil {
			return err
		}
		if folder == "." {
			return nil
		}
	}
}

func (s *Store) syncDirectory(name string) error {
	// Go does not expose filesystem directory flushes on Windows. The node
	// still synchronizes file data there and serializes reads against replacement.
	if runtime.GOOS == "windows" {
		return nil
	}
	dir, err := s.root.Open(name)
	if err == nil {
		err = errors.Join(dir.Sync(), dir.Close())
	}
	if err != nil {
		return fmt.Errorf("sync storage directory: %w", err)
	}
	return nil
}

type lockedFile struct {
	*os.File
	unlock func()
	once   sync.Once
}

func (f *lockedFile) Close() error {
	err := f.File.Close()
	f.once.Do(f.unlock)
	return err
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}
