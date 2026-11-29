package node

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
)

const observedDigestHeader = "X-Blob-Observed-SHA256"

type nodeHandler struct {
	store  *Store
	digest [sha256.Size]byte
	logger *slog.Logger
}

// Handler exposes the node's private data interface. A node and its controller
// share a dedicated 32-byte token encoded in hexadecimal.
func Handler(store *Store, token string, logger *slog.Logger) (http.Handler, error) {
	if err := validateToken(token); err != nil {
		return nil, err
	}
	handler := nodeHandler{store: store, digest: sha256.Sum256([]byte(token)), logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(response http.ResponseWriter, _ *http.Request) {
		response.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/v1/blobs/{tenant}/{digest}/{generation}", handler.blob)
	return mux, nil
}

func (h nodeHandler) blob(response http.ResponseWriter, request *http.Request) {
	response.Header().Set("Cache-Control", "no-store")
	token, ok := strings.CutPrefix(request.Header.Get("Authorization"), "Bearer ")
	digest := sha256.Sum256([]byte(token))
	if !ok || subtle.ConstantTimeCompare(h.digest[:], digest[:]) != 1 {
		response.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(response, "node authentication required", http.StatusUnauthorized)
		return
	}
	blob, err := requestBlob(request)
	if err != nil {
		http.Error(response, "invalid blob identity", http.StatusBadRequest)
		return
	}
	switch request.Method {
	case http.MethodPut:
		if request.ContentLength < 0 {
			http.Error(response, "content length required", http.StatusLengthRequired)
			return
		}
		if request.ContentLength > MaxBlobSize {
			http.Error(response, "blob too large", http.StatusRequestEntityTooLarge)
			return
		}
		if err := h.store.Put(request.Context(), blob, request.ContentLength, request.Body); err != nil {
			h.writeError(response, "store", err)
			return
		}
		response.WriteHeader(http.StatusNoContent)
	case http.MethodGet, http.MethodHead:
		file, size, err := h.store.Read(blob)
		if err != nil {
			h.writeError(response, "read", err)
			return
		}
		defer file.Close()
		response.Header().Set("Content-Type", "application/octet-stream")
		response.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		response.Header().Set("ETag", `"`+hex.EncodeToString(blob.Digest[:])+`"`)
		if request.Method == http.MethodGet {
			if _, err := io.CopyN(response, file, size); err != nil {
				h.logger.Debug("blob transfer stopped", "error", err)
			}
		}
	case http.MethodPost:
		if request.URL.RawQuery != "verify" {
			http.Error(response, "unknown blob operation", http.StatusBadRequest)
			return
		}
		size, err := h.store.Verify(request.Context(), blob)
		if err != nil {
			var mismatch *ChecksumMismatch
			if errors.As(err, &mismatch) {
				response.Header().Set(observedDigestHeader, hex.EncodeToString(mismatch.Actual[:]))
			}
			h.writeError(response, "verify", err)
			return
		}
		response.Header().Set("X-Blob-Size", strconv.FormatInt(size, 10))
		response.WriteHeader(http.StatusNoContent)
	case http.MethodDelete:
		if err := h.store.Delete(blob); err != nil {
			h.writeError(response, "delete", err)
			return
		}
		response.WriteHeader(http.StatusNoContent)
	default:
		response.Header().Set("Allow", "GET, HEAD, PUT, POST, DELETE")
		http.Error(response, "unsupported method", http.StatusMethodNotAllowed)
	}
}

func requestBlob(request *http.Request) (Blob, error) {
	var blob Blob
	tenant, err := strconv.ParseUint(request.PathValue("tenant"), 10, 64)
	if err != nil || tenant == 0 {
		return blob, ErrInvalidBlob
	}
	generation, err := strconv.ParseUint(request.PathValue("generation"), 10, 64)
	if err != nil || generation == 0 {
		return blob, ErrInvalidBlob
	}
	text := request.PathValue("digest")
	if len(text) != 2*len(blob.Digest) {
		return blob, ErrInvalidBlob
	}
	if _, err := hex.Decode(blob.Digest[:], []byte(text)); err != nil {
		return blob, ErrInvalidBlob
	}
	blob.Tenant, blob.Generation = tenant, generation
	return blob, nil
}

func (h nodeHandler) writeError(response http.ResponseWriter, operation string, err error) {
	switch {
	case errors.Is(err, ErrLength):
		http.Error(response, "blob length mismatch", http.StatusBadRequest)
	case errors.Is(err, ErrChecksum):
		http.Error(response, "blob checksum mismatch", http.StatusUnprocessableEntity)
	case errors.Is(err, ErrRetiredBlob):
		http.Error(response, "blob generation removed", http.StatusGone)
	case errors.Is(err, fs.ErrNotExist):
		http.Error(response, "blob missing", http.StatusNotFound)
	default:
		h.logger.Error("storage operation failed", "operation", operation, "error", err)
		http.Error(response, "storage operation failed", http.StatusInternalServerError)
	}
}
