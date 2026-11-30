package gateway

import (
	"net/http"
	"time"

	"github.com/axin2024/object-storage/internal/metadata"
)

func (g native) registerTiers(mux *http.ServeMux) {
	const bucket = "/v1/buckets/{bucket}/"
	const version = bucket + "versions/{version}/"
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
