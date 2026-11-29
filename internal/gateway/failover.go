package gateway

import (
	"net/http"

	"github.com/axin2024/object-storage/internal/metadata"
)

func (g native) registerFailover(mux *http.ServeMux) {
	bucket := "/v1/buckets/{bucket}"
	mux.HandleFunc("GET "+bucket+"/replication/exercises", g.authorize(g.failoverHistory))
	mux.HandleFunc("GET "+bucket+"/replication/versions/{sequence}", g.authorize(g.exerciseVersion))
	mux.HandleFunc("POST "+bucket+"/replication/fence", g.authorize(g.fenceWriter))
	mux.HandleFunc("POST "+bucket+"/replication/rejoin", g.authorize(g.rejoinStandby))
	mux.HandleFunc("POST "+bucket+"/recovery-points/{point}/preview", g.authorize(g.previewFailover))
	mux.HandleFunc("POST "+bucket+"/recovery-points/{point}/promote", g.authorize(g.promoteRecovery))
}

func (g native) exerciseVersion(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	sequence, err := parsePositive(r.PathValue("sequence"))
	if err != nil || sequence == 0 {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	params := r.URL.Query()
	version, err := g.store.ReplicationVersion(r.Context(), p, r.PathValue("bucket"), params.Get("pair"), params.Get("site"), sequence)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, version)
}

func (g native) failoverHistory(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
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
	receipts, err := g.store.ListFailoverReceipts(r.Context(), p, r.PathValue("bucket"), before, limit)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipts)
}

func (g native) fenceWriter(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var input metadata.FenceInput
	if err := readJSON(w, r, &input); err != nil {
		g.failure(w, err)
		return
	}
	receipt, err := g.store.FenceWriter(r.Context(), p, r.PathValue("bucket"), r.Header.Get("Idempotency-Key"), input)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipt)
}

func (g native) rejoinStandby(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var input metadata.RejoinInput
	if err := readJSON(w, r, &input); err != nil {
		g.failure(w, err)
		return
	}
	receipt, err := g.store.RejoinStandby(r.Context(), p, r.PathValue("bucket"), r.Header.Get("Idempotency-Key"), input)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipt)
}

func (g native) previewFailover(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	point, err := parsePositive(r.PathValue("point"))
	if err != nil {
		g.failure(w, err)
		return
	}
	var input struct {
		High      uint64 `json:"known_source_high_water"`
		Isolation string `json:"isolation_receipt"`
	}
	if err := readJSON(w, r, &input); err != nil {
		g.failure(w, err)
		return
	}
	preview, err := g.store.PreviewFailover(r.Context(), p, r.PathValue("bucket"), point, input.High, input.Isolation)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, preview)
}

func (g native) promoteRecovery(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	point, err := parsePositive(r.PathValue("point"))
	if err != nil {
		g.failure(w, err)
		return
	}
	var input metadata.PromoteInput
	if err := readJSON(w, r, &input); err != nil {
		g.failure(w, &metadata.FailoverInputError{Field: "body"})
		return
	}
	receipt, err := g.store.PromoteRecoveryPoint(r.Context(), p, r.PathValue("bucket"), r.Header.Get("Idempotency-Key"), point, input)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipt)
}
