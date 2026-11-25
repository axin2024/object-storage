package node

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStoreCommitsOnlyVerifiedBytes(t *testing.T) {
	directory := t.TempDir()
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	data := []byte("canonical block")
	blob := Blob{Tenant: 7, Digest: sha256.Sum256(data), Generation: 1}
	size := int64(len(data))

	interrupted := errors.New("interrupted transfer")
	err = store.Put(t.Context(), blob, size, io.MultiReader(bytes.NewReader(data[:3]), errorReader{interrupted}))
	if !errors.Is(err, interrupted) {
		t.Fatalf("interrupted write error = %v", err)
	}
	if _, err := store.Verify(t.Context(), blob); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("interrupted write became readable: %v", err)
	}
	if err := store.Put(t.Context(), blob, size-1, bytes.NewReader(data)); !errors.Is(err, ErrLength) {
		t.Fatalf("oversized stream error = %v", err)
	}
	if err := store.Put(t.Context(), blob, size, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	bad := bytes.Repeat([]byte{'x'}, len(data))
	if err := store.Put(t.Context(), blob, size, bytes.NewReader(bad)); !errors.Is(err, ErrChecksum) {
		t.Fatalf("wrong digest error = %v", err)
	}
	if length, err := store.Verify(t.Context(), blob); err != nil || length != size {
		t.Fatalf("expected original copy, length = %d, error = %v", length, err)
	}
	name, err := blob.fileName()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, name), bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(t.Context(), blob); !errors.Is(err, ErrChecksum) {
		t.Fatalf("corrupted file error = %v", err)
	}
	if err := store.Put(t.Context(), blob, size, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(t.Context(), blob); err != nil {
		t.Fatalf("repair verification: %v", err)
	}
	staging, err := filepath.Glob(filepath.Join(directory, filepath.Dir(name), ".upload-*"))
	if err != nil || len(staging) != 0 {
		t.Fatalf("staging files = %v, glob error = %v", staging, err)
	}
}

func TestNodeInterfaceIsolatesTenantsAndGenerations(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	token := strings.Repeat("a", 64)
	handler, err := Handler(store, token, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	data := "sample object part"
	digest := sha256.Sum256([]byte(data))
	key := func(tenant, generation uint64) string {
		return fmt.Sprintf("/v1/blobs/%d/%x/%d", tenant, digest, generation)
	}
	request := func(method, path, body, credential string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if credential != "" {
			req.Header.Set("Authorization", "Bearer "+credential)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != want {
			t.Fatalf("%s %s status = %d, want %d: %s", method, path, response.Code, want, response.Body.String())
		}
		return response
	}
	request(http.MethodGet, "/healthz", "", "", http.StatusNoContent)
	request(http.MethodPut, key(1, 1), data, "", http.StatusUnauthorized)
	request(http.MethodPut, key(1, 1), data, token, http.StatusNoContent)
	request(http.MethodPut, key(1, 2), data, token, http.StatusNoContent)
	request(http.MethodGet, key(2, 2), "", token, http.StatusNotFound)
	request(http.MethodDelete, key(1, 1), "", token, http.StatusNoContent)
	request(http.MethodDelete, key(1, 1), "", token, http.StatusNoContent)
	request(http.MethodGet, key(1, 1), "", token, http.StatusNotFound)
	response := request(http.MethodGet, key(1, 2), "", token, http.StatusOK)
	if response.Body.String() != data || response.Header().Get("ETag") != fmt.Sprintf(`"%x"`, digest) {
		t.Fatal("new generation contents or ETag changed")
	}
	response = request(http.MethodPost, key(1, 2)+"?verify", "", token, http.StatusNoContent)
	if response.Header().Get("X-Blob-Size") != fmt.Sprint(len(data)) {
		t.Fatal("verified size missing")
	}
}

type errorReader struct{ err error }

func (r errorReader) Read([]byte) (int, error) { return 0, r.err }
