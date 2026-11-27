package gateway

import (
	"net/http"

	"github.com/axin2024/object-storage/internal/metadata"
)

func (g native) archiveProtection(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	version, err := parsePositive(request.PathValue("version"))
	if err != nil {
		g.failure(response, err)
		return
	}
	bucket := request.PathValue("bucket")
	var lock metadata.ArchiveProtection
	if request.Method == http.MethodGet {
		lock, err = g.store.ArchiveProtection(request.Context(), principal, bucket, version)
	} else {
		var input metadata.ArchiveUpdate
		if err := readJSON(response, request, &input); err != nil {
			g.failure(response, err)
			return
		}
		lock, err = g.store.SetArchiveProtection(request.Context(), principal, bucket, version, input)
	}
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, lock)
}

func (g native) archiveReleaseHistory(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	version, err := parsePositive(request.PathValue("version"))
	if err != nil {
		g.failure(response, err)
		return
	}
	var before uint64
	if raw := request.URL.Query().Get("before"); raw != "" {
		before, err = parsePositive(raw)
		if err != nil {
			g.failure(response, err)
			return
		}
	}
	limit, err := pageLimit(request)
	if err != nil {
		g.failure(response, err)
		return
	}
	receipts, err := g.store.ArchiveReleaseHistory(request.Context(), principal, request.PathValue("bucket"), version, before, limit)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, receipts)
}

func (g native) archiveRequestRelease(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	version, err := parsePositive(request.PathValue("version"))
	if err != nil {
		g.failure(response, err)
		return
	}
	var input struct {
		Revision uint64 `json:"expected_revision"`
		Reason   string `json:"reason"`
	}
	if err := readJSON(response, request, &input); err != nil {
		g.failure(response, err)
		return
	}
	receipt, err := g.store.RequestArchiveRelease(request.Context(), principal, request.PathValue("bucket"), version, input.Revision,
		request.Header.Get("Idempotency-Key"), input.Reason)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, receipt)
}

func (g native) archiveApproveRelease(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	version, err := parsePositive(request.PathValue("version"))
	if err != nil {
		g.failure(response, err)
		return
	}
	release, err := parsePositive(request.PathValue("release"))
	if err != nil {
		g.failure(response, err)
		return
	}
	receipt, err := g.store.ApproveArchiveRelease(request.Context(), principal, request.PathValue("bucket"), version, release,
		request.Header.Get("Idempotency-Key"))
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, receipt)
}
