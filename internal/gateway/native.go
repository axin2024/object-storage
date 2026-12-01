package gateway

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

type native struct {
	store      *metadata.Store
	controller *cluster.Controller
	logger     *slog.Logger
	sender     *cluster.ReplicationSender
}

func Handler(store *metadata.Store, controller *cluster.Controller, logger *slog.Logger) http.Handler {
	return HandlerWithReplication(store, controller, logger, nil)
}

func HandlerWithReplication(store *metadata.Store, controller *cluster.Controller, logger *slog.Logger, sender *cluster.ReplicationSender) http.Handler {
	gateway := native{store: store, controller: controller, logger: logger, sender: sender}
	mux := http.NewServeMux()
	registerWorkbench(mux)
	gateway.registerReplication(mux)
	gateway.registerRecovery(mux)
	gateway.registerFailover(mux)
	gateway.registerTiers(mux)
	mux.HandleFunc("GET /healthz", gateway.health)
	mux.HandleFunc("GET /v1/buckets", gateway.authorize(gateway.listBuckets))
	mux.HandleFunc("GET /v1/usage", gateway.authorize(gateway.usage))
	mux.HandleFunc("PUT /v1/usage/quota", gateway.authorize(gateway.setQuota))
	mux.HandleFunc("GET /v1/audit", gateway.authorize(gateway.audit))
	mux.HandleFunc("POST /v1/buckets", gateway.authorize(gateway.createBucket))
	mux.HandleFunc("POST /v1/buckets/{bucket}/uploads", gateway.authorize(gateway.beginUpload))
	mux.HandleFunc("GET /v1/buckets/{bucket}/uploads", gateway.authorize(gateway.listUploads))
	mux.HandleFunc("GET /v1/buckets/{bucket}/object", gateway.authorize(gateway.readObject))
	mux.HandleFunc("GET /v1/buckets/{bucket}/integrity", gateway.authorize(gateway.integrity))
	mux.HandleFunc("GET /v1/buckets/{bucket}/object-report.json", gateway.authorize(gateway.objectReport))
	mux.HandleFunc("DELETE /v1/buckets/{bucket}/object", gateway.authorize(gateway.deleteObject))
	mux.HandleFunc("GET /v1/buckets/{bucket}/delete-batches", gateway.authorize(gateway.listDeleteBatches))
	mux.HandleFunc("PUT /v1/buckets/{bucket}/delete-batches/{key}", gateway.authorize(gateway.prepareDeleteBatch))
	mux.HandleFunc("GET /v1/buckets/{bucket}/delete-batches/{key}", gateway.authorize(gateway.getDeleteBatch))
	mux.HandleFunc("POST /v1/buckets/{bucket}/delete-batches/{key}/execute", gateway.authorize(gateway.executeDeleteBatch))
	mux.HandleFunc("GET /v1/buckets/{bucket}/objects", gateway.authorize(gateway.listObjects))
	mux.HandleFunc("GET /v1/buckets/{bucket}/versions/{version}/archive", gateway.authorize(gateway.archiveProtection))
	mux.HandleFunc("PUT /v1/buckets/{bucket}/versions/{version}/archive", gateway.authorize(gateway.archiveProtection))
	mux.HandleFunc("GET /v1/buckets/{bucket}/versions/{version}/archive/releases", gateway.authorize(gateway.archiveReleaseHistory))
	mux.HandleFunc("POST /v1/buckets/{bucket}/versions/{version}/archive/releases", gateway.authorize(gateway.archiveRequestRelease))
	mux.HandleFunc("POST /v1/buckets/{bucket}/versions/{version}/archive/releases/{release}/approve", gateway.authorize(gateway.archiveApproveRelease))
	mux.HandleFunc("GET /v1/uploads/{upload}", gateway.authorize(gateway.getUpload))
	mux.HandleFunc("DELETE /v1/uploads/{upload}", gateway.authorize(gateway.abortUpload))
	mux.HandleFunc("GET /v1/uploads/{upload}/parts", gateway.authorize(gateway.listParts))
	mux.HandleFunc("PUT /v1/uploads/{upload}/parts/{number}", gateway.authorize(gateway.putPart))
	mux.HandleFunc("POST /v1/uploads/{upload}/complete", gateway.authorize(gateway.completeUpload))
	return mux
}

func (g native) authorize(handler func(http.ResponseWriter, *http.Request, metadata.Principal)) http.HandlerFunc {
	return func(response http.ResponseWriter, request *http.Request) {
		response.Header().Set("Cache-Control", "no-store")
		token, ok := strings.CutPrefix(request.Header.Get("Authorization"), "Bearer ")
		if !ok {
			g.failure(response, metadata.ErrCredential)
			return
		}
		principal, err := g.store.Authenticate(request.Context(), token)
		if err != nil {
			g.failure(response, err)
			return
		}
		if raw := request.Header.Get("X-Write-Epoch"); raw != "" {
			epoch, err := parsePositive(raw)
			if err != nil {
				g.failure(response, err)
				return
			}
			request = request.WithContext(metadata.WithWriteEpoch(request.Context(), epoch))
		}
		handler(response, request, principal)
	}
}

func (g native) health(response http.ResponseWriter, request *http.Request) {
	if err := g.store.Ready(request.Context()); err != nil {
		g.logger.Error("metadata readiness check failed", "error", err)
		writeJSON(response, http.StatusServiceUnavailable, problem{Code: "METADATA_UNAVAILABLE"})
		return
	}
	response.WriteHeader(http.StatusNoContent)
}

func (g native) listBuckets(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	limit, err := pageLimit(request)
	if err != nil {
		g.failure(response, err)
		return
	}
	buckets, err := g.store.ListBuckets(request.Context(), principal, request.URL.Query().Get("after"), limit)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, buckets)
}

func (g native) usage(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	usage, err := g.store.Usage(request.Context(), principal)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, usage)
}

func (g native) setQuota(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	var input struct {
		Bytes int64 `json:"quota_bytes"`
	}
	if err := readJSON(response, request, &input); err != nil {
		g.failure(response, err)
		return
	}
	tenant, err := g.store.SetQuota(request.Context(), principal, input.Bytes)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, tenant)
}

func (g native) audit(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	limit, err := pageLimit(request)
	if err != nil {
		g.failure(response, err)
		return
	}
	before, err := parsePositive(request.URL.Query().Get("before"))
	if err != nil {
		g.failure(response, err)
		return
	}
	events, err := g.store.ListAudit(request.Context(), principal, before, limit)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, events)
}

func (g native) createBucket(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	var input struct {
		Name   string                `json:"name"`
		Policy metadata.BucketPolicy `json:"policy"`
	}
	if err := readJSON(response, request, &input); err != nil {
		g.failure(response, err)
		return
	}
	bucket, err := g.store.CreateBucket(request.Context(), principal, input.Name, input.Policy)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusCreated, bucket)
}

func (g native) beginUpload(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	var input struct {
		Key   string `json:"object_key"`
		Bytes *int64 `json:"planned_bytes"`
	}
	if err := readJSON(response, request, &input); err != nil {
		g.failure(response, err)
		return
	}
	upload, err := g.store.BeginUpload(request.Context(), principal, request.PathValue("bucket"), input.Key, input.Bytes)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusCreated, upload)
}

func (g native) listUploads(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	limit, err := pageLimit(request)
	if err != nil {
		g.failure(response, err)
		return
	}
	query := request.URL.Query()
	before, err := parsePositive(query.Get("before"))
	if err != nil {
		g.failure(response, err)
		return
	}
	page, err := g.store.ListUploads(request.Context(), principal, request.PathValue("bucket"), query.Get("state"), before, limit)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, page)
}

func (g native) getUpload(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	upload, err := g.store.GetUpload(request.Context(), principal, request.PathValue("upload"))
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, upload)
}

func (g native) abortUpload(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	upload, err := g.store.AbortUpload(request.Context(), principal, request.PathValue("upload"))
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, upload)
}

func (g native) listParts(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	limit, err := pageLimit(request)
	if err != nil {
		g.failure(response, err)
		return
	}
	after, err := strconv.Atoi(request.URL.Query().Get("after"))
	if err != nil && request.URL.Query().Get("after") != "" {
		g.failure(response, metadata.ErrInvalid)
		return
	}
	parts, err := g.store.ListUploadParts(request.Context(), principal, request.PathValue("upload"), after, limit)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, parts)
}

func (g native) putPart(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	if request.ContentLength < 0 {
		writeJSON(response, http.StatusLengthRequired, problem{Code: "LENGTH_REQUIRED"})
		return
	}
	if request.ContentLength > node.MaxBlobSize {
		writeJSON(response, http.StatusRequestEntityTooLarge, problem{Code: "PART_TOO_LARGE"})
		return
	}
	number, err := strconv.Atoi(request.PathValue("number"))
	if err != nil {
		g.failure(response, metadata.ErrInvalid)
		return
	}
	input := cluster.PartInput{Number: number, Size: request.ContentLength}
	if checksum := request.Header.Get("X-Checksum-SHA256"); checksum != "" {
		var digest [32]byte
		if len(checksum) != 64 {
			g.failure(response, metadata.ErrInvalid)
			return
		}
		if _, err := hex.Decode(digest[:], []byte(checksum)); err != nil {
			g.failure(response, metadata.ErrInvalid)
			return
		}
		input.Digest = &digest
	}
	if replacement := request.Header.Get("X-Replace-Part-Revision"); replacement != "" {
		value, err := strconv.ParseUint(replacement, 10, 64)
		if err != nil {
			g.failure(response, metadata.ErrInvalid)
			return
		}
		input.Replace = &value
	}
	part, err := g.controller.PutPart(request.Context(), principal, request.PathValue("upload"), input, request.Body)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, part)
}

func (g native) completeUpload(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	var input metadata.CompletionRequest
	if err := readLimitedJSON(response, request, &input, 2<<20); err != nil {
		g.failure(response, err)
		return
	}
	version, err := g.controller.Complete(request.Context(), principal, request.PathValue("upload"), input)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, version)
}

type problem struct {
	Code         string                    `json:"code"`
	MissingParts []int                     `json:"missing_parts,omitempty"`
	Field        string                    `json:"field,omitempty"`
	Rule         *metadata.ReplicationRule `json:"rule,omitempty"`
}

func (g native) failure(response http.ResponseWriter, err error) {
	var status int
	var code string
	var missing *metadata.MissingParts
	var invalidFailover *metadata.FailoverInputError
	var staleFailover *metadata.FailoverStateError
	switch {
	case errors.Is(err, metadata.ErrCredential):
		response.Header().Set("WWW-Authenticate", "Bearer")
		status, code = http.StatusUnauthorized, "UNAUTHORIZED"
	case errors.Is(err, metadata.ErrForbidden):
		status, code = http.StatusForbidden, "FORBIDDEN"
	case errors.Is(err, metadata.ErrNotFound):
		status, code = http.StatusNotFound, "NOT_FOUND"
	case errors.Is(err, metadata.ErrQuorum):
		status, code = http.StatusServiceUnavailable, "REPLICA_QUORUM_UNAVAILABLE"
	case errors.Is(err, cluster.ErrNoReadableReplica):
		status, code = http.StatusServiceUnavailable, "OBJECT_DATA_UNAVAILABLE"
	case errors.As(err, &missing):
		writeJSON(response, http.StatusConflict, problem{Code: "MISSING_PARTS", MissingParts: missing.Numbers})
		return
	case errors.Is(err, metadata.ErrManifest):
		status, code = http.StatusConflict, "MANIFEST_CONFLICT"
	case errors.Is(err, metadata.ErrCondition):
		status, code = http.StatusPreconditionFailed, "VERSION_CONDITION_FAILED"
	case errors.Is(err, metadata.ErrVersionPruned):
		status, code = http.StatusGone, "OBJECT_VERSION_PRUNED"
	case errors.Is(err, metadata.ErrTierRestore):
		status, code = http.StatusConflict, "COLD_RESTORE_REQUIRED"
	case errors.Is(err, metadata.ErrPoolPlanBlocked):
		status, code = http.StatusConflict, "POOL_CAPACITY_OR_DOMAIN_UNAVAILABLE"
	case errors.Is(err, metadata.ErrTierRateRequired):
		status, code = http.StatusConflict, "TIER_RATE_REQUIRED"
	case errors.Is(err, metadata.ErrTierUnavailable):
		status, code = http.StatusServiceUnavailable, "TIER_UNAVAILABLE"
	case errors.Is(err, metadata.ErrArchiveUnavailable):
		status, code = http.StatusGone, "ARCHIVE_UNAVAILABLE"
	case errors.Is(err, metadata.ErrRecoveryUnavailable):
		status, code = http.StatusConflict, "RECOVERY_UNAVAILABLE"
	case errors.As(err, &invalidFailover):
		writeJSON(response, http.StatusUnprocessableEntity, problem{Code: "FAILOVER_INPUT", Field: invalidFailover.Field})
		return
	case errors.As(err, &staleFailover):
		writeJSON(response, http.StatusConflict, problem{Code: "FAILOVER_STATE_CHANGED", Rule: &staleFailover.Rule})
		return
	case errors.Is(err, metadata.ErrWriteEpoch):
		status, code = http.StatusConflict, "WRITE_EPOCH_CONFLICT"
	case errors.Is(err, metadata.ErrReplicaSequence):
		status, code = http.StatusConflict, "REPLICATION_SEQUENCE_CONFLICT"
	case errors.Is(err, errReplicationSenderUnavailable):
		status, code = http.StatusServiceUnavailable, "REPLICATION_SENDER_UNAVAILABLE"
	case errors.Is(err, metadata.ErrPairOffer):
		status, code = http.StatusConflict, "PAIR_OFFER_INVALID"
	case errors.Is(err, metadata.ErrSiteUnconfigured):
		status, code = http.StatusConflict, "SITE_NOT_CONFIGURED"
	case errors.Is(err, metadata.ErrInvalid), errors.Is(err, node.ErrLength), errors.Is(err, io.ErrUnexpectedEOF):
		status, code = http.StatusBadRequest, "INVALID_INPUT"
	case errors.Is(err, metadata.ErrUploadExpired):
		status, code = http.StatusGone, "UPLOAD_EXPIRED"
	case errors.Is(err, metadata.ErrPartConflict):
		status, code = http.StatusConflict, "PART_CONFLICT"
	case errors.Is(err, metadata.ErrConflict), errors.Is(err, metadata.ErrUploadClosed):
		status, code = http.StatusConflict, "CONFLICT"
	case errors.Is(err, metadata.ErrQuota):
		status, code = http.StatusInsufficientStorage, "QUOTA_EXCEEDED"
	case errors.Is(err, node.ErrChecksum):
		status, code = http.StatusUnprocessableEntity, "CHECKSUM_MISMATCH"
	default:
		g.logger.Error("gateway request failed", "error", err)
		status, code = http.StatusInternalServerError, "INTERNAL_ERROR"
	}
	writeJSON(response, status, problem{Code: code})
}

func pageLimit(request *http.Request) (int, error) {
	value := request.URL.Query().Get("limit")
	if value == "" {
		return 100, nil
	}
	limit, err := strconv.Atoi(value)
	if err != nil || limit < 1 || limit > 1000 {
		return 0, metadata.ErrInvalid
	}
	return limit, nil
}

func readJSON(response http.ResponseWriter, request *http.Request, value any) error {
	return readLimitedJSON(response, request, value, 64<<10)
}

func readLimitedJSON(response http.ResponseWriter, request *http.Request, value any, limit int64) error {
	decoder := json.NewDecoder(http.MaxBytesReader(response, request.Body, limit))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return metadata.ErrInvalid
	}
	if err := decoder.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return metadata.ErrInvalid
	}
	return nil
}

func writeJSON(response http.ResponseWriter, status int, value any) {
	response.Header().Set("Content-Type", "application/json")
	response.WriteHeader(status)
	json.NewEncoder(response).Encode(value)
}
