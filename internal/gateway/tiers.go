package gateway

import (
	"net/http"
	"time"

	"github.com/axin2024/object-storage/internal/metadata"
)

func (g native) registerTiers(mux *http.ServeMux) {
	const bucket = "/v1/buckets/{bucket}/"
	const version = bucket + "versions/{version}/"
	mux.HandleFunc("POST "+bucket+"prefix-recoveries/preview", g.authorize(g.prefixRecoveryPlan))
	mux.HandleFunc("POST "+bucket+"prefix-recoveries", g.authorize(g.prefixRecoveryPlan))
	mux.HandleFunc("GET "+bucket+"prefix-recoveries/{job}", g.authorize(g.prefixRecoveryJob))
	mux.HandleFunc("POST "+bucket+"prefix-recoveries/{job}/approve", g.authorize(g.prefixRecoveryJob))
	mux.HandleFunc("POST "+bucket+"prefix-recoveries/{job}/run", g.authorize(g.prefixRecoveryJob))
	mux.HandleFunc("GET "+bucket+"physical-usage", g.authorize(func(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
		report, err := g.controller.PhysicalUsage(r.Context(), p, r.PathValue("bucket"), r.URL.Query().Get("prefix"))
		tierResponse(g, w, report, err)
	}))
	mux.HandleFunc("POST "+bucket+"physical-migrations/preview", g.authorize(g.physicalPreview))
	mux.HandleFunc("POST "+bucket+"physical-migrations", g.authorize(g.startPhysical))
	mux.HandleFunc("GET "+bucket+"physical-migrations/{job}", g.authorize(g.physicalJob))
	mux.HandleFunc("POST "+bucket+"physical-migrations/{job}/run", g.authorize(g.physicalJob))
	mux.HandleFunc("POST "+bucket+"tier-policy/preview", g.authorize(g.tierPolicy))
	mux.HandleFunc("POST "+bucket+"tier-policy", g.authorize(g.tierPolicy))
	mux.HandleFunc("GET "+bucket+"tier-jobs", g.authorize(g.tierJobs))
	mux.HandleFunc("GET "+version+"tier", g.authorize(g.versionTier))
	mux.HandleFunc("POST "+version+"tier/restore", g.authorize(g.versionTier))
	mux.HandleFunc("PUT "+version+"tags", g.authorize(g.tierTags))
	mux.HandleFunc("GET "+bucket+"tier-rates", g.authorize(g.tierRates))
	mux.HandleFunc("POST "+bucket+"tier-rates", g.authorize(g.tierRates))
	mux.HandleFunc("GET "+bucket+"tier-costs", g.authorize(g.tierCosts))
}

func (g native) physicalPreview(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var filter metadata.MigrationFilter
	if err := readJSON(w, r, &filter); err != nil {
		g.failure(w, err)
		return
	}
	result, err := g.store.PreviewMigration(r.Context(), p, r.PathValue("bucket"), filter)
	tierResponse(g, w, result, err)
}

func (g native) prefixRecoveryPlan(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var in struct {
		metadata.RecoveryFilter
		RequestKey string `json:"request_key"`
	}
	if err := readJSON(w, r, &in); err != nil {
		g.failure(w, err)
		return
	}
	if r.Pattern == "POST /v1/buckets/{bucket}/prefix-recoveries/preview" {
		in.RequestKey = ""
	} else if in.RequestKey == "" {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	job, err := g.store.PlanPrefixRecovery(r.Context(), p, r.PathValue("bucket"), in.RequestKey, in.RecoveryFilter)
	tierResponse(g, w, job, err)
}

func (g native) prefixRecoveryJob(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	id, err := parsePositive(r.PathValue("job"))
	if err != nil || id == 0 {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	bucket := r.PathValue("bucket")
	if r.Pattern == "POST /v1/buckets/{bucket}/prefix-recoveries/{job}/approve" {
		if err = g.store.ApprovePrefixRecovery(r.Context(), p, bucket, id); err != nil {
			g.failure(w, err)
			return
		}
	}
	var job metadata.PrefixRecovery
	if r.Pattern == "POST /v1/buckets/{bucket}/prefix-recoveries/{job}/run" {
		job, err = g.controller.RunPrefixRecovery(r.Context(), p, bucket, id)
	} else {
		job, err = g.store.PrefixRecovery(r.Context(), p, bucket, id)
	}
	tierResponse(g, w, job, err)
}

func (g native) startPhysical(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var input struct {
		metadata.MigrationFilter
		RequestKey string `json:"request_key"`
	}
	if err := readJSON(w, r, &input); err != nil {
		g.failure(w, err)
		return
	}
	job, err := g.store.StartPhysicalMigration(r.Context(), p, r.PathValue("bucket"), input.RequestKey, input.MigrationFilter)
	tierResponse(g, w, job, err)
}

func (g native) physicalJob(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	id, err := parsePositive(r.PathValue("job"))
	if err != nil || id == 0 {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	var job metadata.PhysicalMigration
	if r.Method == http.MethodGet {
		job, err = g.store.PhysicalMigration(r.Context(), p, r.PathValue("bucket"), id)
	} else {
		job, err = g.controller.RunPhysicalMigration(r.Context(), p, r.PathValue("bucket"), id)
	}
	tierResponse(g, w, job, err)
}

func (g native) tierPolicy(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var input metadata.TierPolicy
	if err := readJSON(w, r, &input); err != nil {
		g.failure(w, err)
		return
	}
	publish := r.Pattern == "POST /v1/buckets/{bucket}/tier-policy"
	if publish && !g.controller.TierEnabled() {
		g.failure(w, metadata.ErrTierUnavailable)
		return
	}
	preview, err := g.store.TierPolicy(r.Context(), p, r.PathValue("bucket"), input, publish)
	tierResponse(g, w, preview, err)
}

func (g native) tierJobs(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	before, err := parsePositive(r.URL.Query().Get("before"))
	if err != nil {
		g.failure(w, err)
		return
	}
	limit, err := pageLimit(r)
	if err != nil {
		g.failure(w, err)
		return
	}
	report, err := g.store.TierJobs(r.Context(), p, r.PathValue("bucket"), before, limit)
	tierResponse(g, w, report, err)
}

func (g native) versionTier(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	version, err := parsePositive(r.PathValue("version"))
	if err != nil || version == 0 {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	var input struct {
		Seconds uint32 `json:"window_seconds"`
	}
	if r.Method == http.MethodPost {
		if !g.controller.TierEnabled() {
			g.failure(w, metadata.ErrTierUnavailable)
			return
		}
		if err := readJSON(w, r, &input); err != nil {
			g.failure(w, err)
			return
		}
		if input.Seconds == 0 {
			g.failure(w, metadata.ErrInvalid)
			return
		}
	}
	result, err := g.store.VersionTier(r.Context(), p, r.PathValue("bucket"), version, input.Seconds)
	tierResponse(g, w, result, err)
}

func (g native) tierTags(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	version, err := parsePositive(r.PathValue("version"))
	if err != nil || version == 0 {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	var tags map[string]string
	if err := readJSON(w, r, &tags); err != nil {
		g.failure(w, err)
		return
	}
	if err := g.store.SetTierTags(r.Context(), p, r.PathValue("bucket"), version, tags); err != nil {
		g.failure(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (g native) tierRates(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	var input *metadata.TierRateInput
	if r.Method == http.MethodPost {
		input = &metadata.TierRateInput{}
		if err := readJSON(w, r, input); err != nil {
			g.failure(w, err)
			return
		}
	}
	result, err := g.store.TierRates(r.Context(), p, r.PathValue("bucket"), input)
	tierResponse(g, w, result, err)
}

func (g native) tierCosts(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	q := r.URL.Query()
	from, err := time.Parse(time.RFC3339Nano, q.Get("from"))
	if err != nil {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	to, err := time.Parse(time.RFC3339Nano, q.Get("to"))
	if err != nil {
		g.failure(w, metadata.ErrInvalid)
		return
	}
	result, err := g.store.TierCosts(r.Context(), p, r.PathValue("bucket"), from, to, q.Get("currency"))
	tierResponse(g, w, result, err)
}

func tierResponse(g native, w http.ResponseWriter, value any, err error) {
	if err != nil {
		g.failure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
