package gateway

import (
	"archive/zip"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/metadata"
)

func (g native) registerRecovery(mux *http.ServeMux) {
	path := "/v1/buckets/{bucket}/recovery-points"
	mux.HandleFunc("GET "+path, g.authorize(g.listRecovery))
	mux.HandleFunc("POST "+path, g.authorize(g.createRecovery))
	mux.HandleFunc("GET "+path+"/{point}", g.authorize(g.recoveryManifest))
	mux.HandleFunc("POST "+path+"/{point}/verify", g.authorize(g.verifyRecovery))
	mux.HandleFunc("GET "+path+"/{point}/attestation", g.authorize(g.attestRecovery))
	mux.HandleFunc("POST "+path+"/{point}/compare", g.authorize(g.compareRecovery))
	mux.HandleFunc("GET "+path+"/{point}/restore.zip", g.authorize(g.restoreRecovery))
}

func (g native) listRecovery(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	limit, err := pageLimit(r)
	if err != nil {
		g.failure(w, err)
		return
	}
	before, err := parsePositive(r.URL.Query().Get("before"))
	if err != nil {
		g.failure(w, err)
		return
	}
	points, err := g.store.ListRecoveryPoints(r.Context(), p, r.PathValue("bucket"), before, limit)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, points)
}

func (g native) createRecovery(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var input struct {
		Prefix     string  `json:"prefix"`
		Checkpoint *uint64 `json:"checkpoint_seq"`
	}
	if err := readJSON(w, r, &input); err != nil {
		g.failure(w, err)
		return
	}
	point, err := g.store.CreateRecoveryPoint(r.Context(), p, r.PathValue("bucket"), input.Prefix, input.Checkpoint)
	if err != nil {
		g.failure(w, err)
		return
	}
	w.Header().Set("Location", r.URL.Path+"/"+strconv.FormatUint(point.ID, 10))
	writeJSON(w, http.StatusAccepted, point)
}

func (g native) recoveryManifest(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	id, err := parsePositive(r.PathValue("point"))
	if err != nil {
		g.failure(w, err)
		return
	}
	limit, err := pageLimit(r)
	if err != nil {
		g.failure(w, err)
		return
	}
	after, err := parsePositive(r.URL.Query().Get("after"))
	if err != nil {
		g.failure(w, err)
		return
	}
	page, err := g.store.RecoveryEntries(r.Context(), p, r.PathValue("bucket"), id, after, r.URL.Query().Get("prefix"), limit)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (g native) verifyRecovery(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	id, err := parsePositive(r.PathValue("point"))
	if err != nil {
		g.failure(w, err)
		return
	}
	var input struct {
		Cursor uint64 `json:"verified_seq"`
		Limit  int    `json:"limit"`
	}
	if err := readJSON(w, r, &input); err != nil || input.Limit < 1 || input.Limit > 128 {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	bucket := r.PathValue("bucket")
	page, err := g.store.RecoveryEntries(r.Context(), p, bucket, id, input.Cursor, "", input.Limit)
	if err != nil {
		g.failure(w, err)
		return
	}
	if !p.CanAdmin(page.Point.BucketID) {
		g.failure(w, metadata.ErrForbidden)
		return
	}
	if page.Point.State != "pending" {
		writeJSON(w, http.StatusOK, page.Point)
		return
	}
	if !page.Point.Active || input.Cursor != page.Point.Cursor {
		g.failure(w, metadata.ErrConflict)
		return
	}
	results := make([]string, 0, len(page.Entries))
	for _, entry := range page.Entries {
		switch {
		case entry.Kind == "delete_marker":
			results = append(results, "delete_marker")
		case entry.Pruned:
			results = append(results, "pruned")
		default:
			object, err := g.store.Object(r.Context(), p, bucket, entry.Key, entry.Version, true)
			if err != nil {
				g.failure(w, err)
				return
			}
			blocks := make([]metadata.Block, 0, len(object.Blocks))
			for _, block := range object.Blocks {
				blocks = append(blocks, block.Block)
			}
			actual, err := g.controller.VerifyReplicaBlocks(r.Context(), blocks)
			if err != nil && (r.Context().Err() != nil || !errors.Is(err, cluster.ErrNoReadableReplica)) {
				g.failure(w, err)
				return
			}
			if err != nil || entry.SHA256 == nil || *entry.SHA256 != actual {
				results = append(results, "damaged")
			} else {
				results = append(results, "verified")
			}
		}
	}
	point, err := g.store.CommitRecoveryCheck(r.Context(), p, bucket, id, input.Cursor, results)
	if err != nil {
		g.failure(w, err)
		return
	}
	status := http.StatusOK
	if point.State == "pending" {
		status = http.StatusAccepted
	}
	writeJSON(w, status, point)
}

func (g native) attestRecovery(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	id, err := parsePositive(r.PathValue("point"))
	if err != nil {
		g.failure(w, err)
		return
	}
	_, ticket, err := g.store.CompareRecoveryPoint(r.Context(), p, r.PathValue("bucket"), id, "")
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"attestation": ticket})
}

func (g native) compareRecovery(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	id, err := parsePositive(r.PathValue("point"))
	if err != nil {
		g.failure(w, err)
		return
	}
	var input struct {
		Peer string `json:"peer_attestation"`
	}
	if err := readJSON(w, r, &input); err != nil || input.Peer == "" {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	comparison, _, err := g.store.CompareRecoveryPoint(r.Context(), p, r.PathValue("bucket"), id, input.Peer)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, comparison)
}

func (g native) restoreRecovery(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	id, err := parsePositive(r.PathValue("point"))
	if err != nil {
		g.failure(w, err)
		return
	}
	after, err := parsePositive(r.URL.Query().Get("after"))
	if err != nil {
		g.failure(w, err)
		return
	}
	bucket := r.PathValue("bucket")
	page, err := g.store.RecoveryEntries(r.Context(), p, bucket, id, after, r.URL.Query().Get("prefix"), 50)
	if err != nil {
		g.failure(w, err)
		return
	}
	if page.Point.State == "pending" || !page.Point.Active {
		g.failure(w, metadata.ErrRecoveryUnavailable)
		return
	}
	index, err := json.Marshal(page)
	if err != nil {
		g.failure(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="recovery-%d-%d.zip"`, id, after))
	archive := zip.NewWriter(w)
	if err := g.writeRecoveryArchive(r, p, bucket, page, index, archive); err != nil {
		g.logger.Warn("recovery download interrupted", "point", id, "error", err)
		panic(http.ErrAbortHandler)
	}
}

func (g native) writeRecoveryArchive(r *http.Request, p metadata.Principal, bucket string, page metadata.RecoveryEntryPage, index []byte, archive *zip.Writer) error {
	file, err := archive.Create("manifest.json")
	if err != nil {
		return err
	}
	if _, err := file.Write(index); err != nil {
		return err
	}
	for _, entry := range page.Entries {
		if entry.Result != "verified" {
			continue
		}
		object, err := g.store.RecoveryObject(r.Context(), p, bucket, page.Point.ID, entry.Sequence)
		if err != nil {
			return err
		}
		member, err := archive.CreateHeader(&zip.FileHeader{Name: fmt.Sprintf("versions/%020d.bin", entry.Sequence), Method: zip.Store})
		if err != nil {
			return err
		}
		if err := g.controller.StreamObject(r.Context(), object, 0, object.Bytes, member, nil); err != nil {
			return err
		}
	}
	return archive.Close()
}
