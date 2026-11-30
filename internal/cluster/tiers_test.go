package cluster

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"testing"

	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

func TestTierCandidateRequiresExactLengthAndDigest(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	name := metadata.NewTierLocation()
	hash := sha256.Sum256([]byte("original"))
	digest := hex.EncodeToString(hash[:])
	version := metadata.Version{Bytes: 8, SHA256: &digest}
	for _, tc := range []struct {
		bytes string
		want  error
	}{{"short", node.ErrLength}, {"modified", node.ErrChecksum}, {"original", nil}} {
		if err := root.WriteFile(name, []byte(tc.bytes), 0o600); err != nil {
			t.Fatal(err)
		}
		file, err := openVerifiedTierFile(t.Context(), root, name, version)
		if file != nil {
			file.Close()
		}
		if !errors.Is(err, tc.want) {
			t.Fatalf("verify %q returned %v, expected %v", tc.bytes, err, tc.want)
		}
	}
}
