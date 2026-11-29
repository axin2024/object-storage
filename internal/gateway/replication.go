package gateway

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/axin2024/object-storage/internal/metadata"
)

var errReplicationSenderUnavailable = errors.New("replication peer origin is not configured on the gateway")

func (g native) registerReplication(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/site", g.authorize(g.siteIdentity))
	mux.HandleFunc("GET /v1/buckets/{bucket}/replication", g.authorize(g.replicationRule))
	mux.HandleFunc("GET /v1/buckets/{bucket}/replication/progress", g.authorize(g.replicationProgress))
	mux.HandleFunc("GET /v1/buckets/{bucket}/replication/queue", g.authorize(g.replicationQueue))
	mux.HandleFunc("GET /v1/buckets/{bucket}/replication/queue/{sequence}", g.authorize(g.replicationQueueVersion))
	mux.HandleFunc("POST /v1/buckets/{bucket}/replication/retry", g.authorize(g.retryReplication))
	mux.HandleFunc("POST /v1/buckets/{bucket}/replication/offer", g.authorize(g.replicationOffer))
	mux.HandleFunc("POST /v1/buckets/{bucket}/replication/confirm", g.authorize(g.replicationConfirm))
	mux.HandleFunc("GET /v1/replication/{pair}/checkpoint", g.replicaCheckpoint)
	mux.HandleFunc("POST /v1/replication/{pair}/versions/{sequence}", g.replicaPrepare)
	mux.HandleFunc("PUT /v1/replication/{pair}/versions/{sequence}/parts/{part}", g.replicaPart)
	mux.HandleFunc("POST /v1/replication/{pair}/versions/{sequence}/commit", g.replicaCommit)
}

func (g native) retryReplication(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var input struct {
		Sequence uint64 `json:"source_seq"`
	}
	if err := readJSON(w, r, &input); err != nil || input.Sequence == 0 {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	if g.sender == nil {
		g.failure(w, errReplicationSenderUnavailable)
		return
	}
	rule, err := g.sender.Retry(r.Context(), p, r.PathValue("bucket"), input.Sequence)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rule)
}

func (g native) replicationProgress(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	progress, err := g.store.ReplicationProgress(r.Context(), p, r.PathValue("bucket"))
	if err != nil {
		g.failure(w, err)
		return
	}
	result := struct {
		metadata.ReplicationProgress
		PeerOrigin string `json:"peer_origin,omitempty"`
	}{ReplicationProgress: progress}
	if g.sender != nil {
		result.PeerOrigin = g.sender.PeerOrigin()
	}
	writeJSON(w, http.StatusOK, result)
}

func (g native) replicationQueue(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var after uint64
	var err error
	if raw := r.URL.Query().Get("after"); raw != "" {
		after, err = parsePositive(raw)
	}
	if err != nil {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	page, err := g.store.ReplicationQueue(r.Context(), p, r.PathValue("bucket"), after)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (g native) replicationQueueVersion(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	sequence, err := parsePositive(r.PathValue("sequence"))
	if err != nil || sequence == 0 {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	version, err := g.store.ReplicationQueueVersion(r.Context(), p, r.PathValue("bucket"), sequence)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, version)
}

func (g native) peerRequest(w http.ResponseWriter, r *http.Request, expected metadata.ReplicaRequest) (metadata.ReplicaRequest, bool) {
	w.Header().Set("Cache-Control", "no-store")
	if expected.Operation != "checkpoint" {
		sequence, err := parsePositive(r.PathValue("sequence"))
		if err != nil || sequence == 0 {
			g.failure(w, metadata.ErrInvalid)
			return metadata.ReplicaRequest{}, false
		}
		expected.Sequence = sequence
	}
	request, err := g.store.AuthorizeReplicaRequest(r.Context(), r.PathValue("pair"), expected, r.Header.Get("X-Replication-Signature"))
	if err != nil {
		g.failure(w, err)
		return metadata.ReplicaRequest{}, false
	}
	return request, true
}

func (g native) replicaCheckpoint(w http.ResponseWriter, r *http.Request) {
	request, ok := g.peerRequest(w, r, metadata.ReplicaRequest{Operation: "checkpoint"})
	if !ok {
		return
	}
	receipt, err := g.store.ReplicaCheckpoint(r.Context(), request)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipt)
}

func (g native) replicaPrepare(w http.ResponseWriter, r *http.Request) {
	var manifest metadata.ReplicaManifest
	if err := readLimitedJSON(w, r, &manifest, 2<<20); err != nil {
		g.failure(w, err)
		return
	}
	digest, err := manifest.Digest()
	if err != nil {
		g.failure(w, err)
		return
	}
	request, ok := g.peerRequest(w, r, metadata.ReplicaRequest{Operation: "prepare", Digest: digest})
	if !ok {
		return
	}
	receipt, err := g.store.PrepareReplicaVersion(r.Context(), request, manifest)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipt)
}

func (g native) replicaPart(w http.ResponseWriter, r *http.Request) {
	part, err := strconv.Atoi(r.PathValue("part"))
	if err != nil || part < 1 || part > 10000 || r.ContentLength < 0 {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	request, ok := g.peerRequest(w, r, metadata.ReplicaRequest{Operation: "part", Part: part, Digest: r.Header.Get("X-Content-SHA256")})
	if !ok {
		return
	}
	if err := g.controller.PutReplicaPart(r.Context(), request, r.ContentLength, r.Body); err != nil {
		g.failure(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (g native) replicaCommit(w http.ResponseWriter, r *http.Request) {
	request, ok := g.peerRequest(w, r, metadata.ReplicaRequest{Operation: "commit"})
	if !ok {
		return
	}
	receipt, err := g.controller.CopyReplicaVersion(r.Context(), request)
	if err != nil {
		g.failure(w, err)
		return
	}
	status := http.StatusAccepted
	if receipt.LocalVersion != 0 {
		status = http.StatusOK
	}
	writeJSON(w, status, receipt)
}

func (g native) siteIdentity(w http.ResponseWriter, r *http.Request, _ metadata.Principal) {
	site, err := g.store.StorageSite(r.Context())
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, site)
}

func (g native) replicationRule(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	rule, err := g.store.ReplicationRule(r.Context(), p, r.PathValue("bucket"))
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rule)
}

func (g native) replicationOffer(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var input metadata.ReplicationPairInput
	if err := readJSON(w, r, &input); err != nil {
		g.failure(w, err)
		return
	}
	offer, err := g.store.PrepareReplicationPair(r.Context(), p, r.PathValue("bucket"), input)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, offer)
}

func (g native) replicationConfirm(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var input struct {
		Ticket   string `json:"peer_ticket"`
		Revision uint64 `json:"expected_revision"`
	}
	if err := readJSON(w, r, &input); err != nil {
		g.failure(w, err)
		return
	}
	rule, err := g.store.ConfirmReplicationPair(r.Context(), p, r.PathValue("bucket"), input.Ticket, input.Revision)
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rule)
}
