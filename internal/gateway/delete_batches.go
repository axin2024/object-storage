package gateway

import (
	"net/http"

	"github.com/axin2024/object-storage/internal/metadata"
)

func (g native) listDeleteBatches(w http.ResponseWriter, r *http.Request, principal metadata.Principal) {
	before, err := parsePositive(r.URL.Query().Get("before"))
	if err != nil {
		g.failure(w, err)
		return
	}
	receipts, err := g.store.ListDeleteBatches(r.Context(), principal, r.PathValue("bucket"), before)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipts)
}

func (g native) prepareDeleteBatch(w http.ResponseWriter, r *http.Request, principal metadata.Principal) {
	var input struct {
		Items []metadata.DeleteBatchItem `json:"items"`
	}
	if err := readLimitedJSON(w, r, &input, 384<<10); err != nil {
		g.failure(w, err)
		return
	}
	receipt, err := g.store.PrepareDeleteBatch(r.Context(), principal, r.PathValue("bucket"), r.PathValue("key"), input.Items)
	g.writeDeleteBatch(w, receipt, err)
}

func (g native) getDeleteBatch(w http.ResponseWriter, r *http.Request, principal metadata.Principal) {
	receipt, err := g.store.GetDeleteBatch(r.Context(), principal, r.PathValue("bucket"), r.PathValue("key"))
	g.writeDeleteBatch(w, receipt, err)
}

func (g native) executeDeleteBatch(w http.ResponseWriter, r *http.Request, principal metadata.Principal) {
	receipt, err := g.store.ExecuteDeleteBatch(r.Context(), principal, r.PathValue("bucket"), r.PathValue("key"))
	g.writeDeleteBatch(w, receipt, err)
}

func (g native) writeDeleteBatch(w http.ResponseWriter, receipt metadata.DeleteBatch, err error) {
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipt)
}
