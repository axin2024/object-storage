package gateway

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/axin2024/object-storage/internal/metadata"
)

func (g native) readObject(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	query := request.URL.Query()
	bucket, key := request.PathValue("bucket"), query.Get("key")
	version, err := parsePositive(query.Get("version_id"))
	if err != nil {
		g.failure(response, err)
		return
	}
	object, err := g.store.Object(request.Context(), principal, bucket, key, version, request.Method == http.MethodGet)
	if err != nil {
		if object.Kind == "delete_marker" {
			response.Header().Set("X-Delete-Marker", strconv.FormatUint(object.ID, 10))
		}
		g.failure(response, err)
		return
	}
	etag := `"` + *object.SHA256 + `"`
	header := response.Header()
	header.Set("ETag", etag)
	header.Set("X-Object-Version", strconv.FormatUint(object.ID, 10))
	header.Set("X-Storage-Layer", object.Tier.Layer)
	if object.Tier.Layer == "cold" {
		restoreStatus := "required"
		if job := object.Tier.Restore; job != nil {
			restoreStatus = job.Status
			if job.AvailableUntil != nil && job.Status == "complete" {
				header.Set("X-Restore-Until", job.AvailableUntil.UTC().Format(http.TimeFormat))
			}
		}
		header.Set("X-Restore-Status", restoreStatus)
	}
	header.Set("Last-Modified", object.CreatedAt.UTC().Format(http.TimeFormat))
	header.Set("Accept-Ranges", "bytes")
	header.Set("X-Content-Type-Options", "nosniff")
	if condition := request.Header.Get("If-Match"); condition != "" && !etagListed(condition, etag, false) {
		g.failure(response, metadata.ErrCondition)
		return
	}
	if condition := request.Header.Get("If-None-Match"); condition != "" && etagListed(condition, etag, true) {
		response.WriteHeader(http.StatusNotModified)
		return
	}
	start, count, status := int64(0), object.Bytes, http.StatusOK
	rangeText := request.Header.Get("Range")
	ifRange := request.Header.Get("If-Range")
	if rangeText != "" && request.Method == http.MethodGet && (ifRange == "" || ifRange == etag) {
		var ok bool
		start, count, ok = byteRange(rangeText, object.Bytes)
		if !ok {
			header.Set("Content-Range", fmt.Sprintf("bytes */%d", object.Bytes))
			writeJSON(response, http.StatusRequestedRangeNotSatisfiable, problem{Code: "RANGE_NOT_SATISFIABLE"})
			return
		}
		status = http.StatusPartialContent
	}
	started := false
	begin := func() {
		if status == http.StatusPartialContent {
			header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+count-1, object.Bytes))
		}
		header.Set("Content-Type", "application/octet-stream")
		header.Set("Content-Disposition", "attachment")
		header.Set("Content-Length", strconv.FormatInt(count, 10))
		response.WriteHeader(status)
		started = true
	}
	if request.Method == http.MethodHead {
		begin()
		return
	}
	if err := g.controller.StreamTierObject(request.Context(), object, start, count, response, begin); err != nil {
		if started {
			g.logger.Warn("object response was interrupted", "version_id", object.ID, "error", err)
			panic(http.ErrAbortHandler)
		}
		g.failure(response, err)
	}
}

func (g native) integrity(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	query := request.URL.Query()
	version, err := parsePositive(query.Get("version_id"))
	if err != nil {
		g.failure(response, err)
		return
	}
	result, err := g.store.ObjectIntegrity(request.Context(), principal, request.PathValue("bucket"), query.Get("key"), version)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, result)
}

func (g native) objectReport(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	query := request.URL.Query()
	version, err := parsePositive(query.Get("version_id"))
	if err != nil {
		g.failure(response, err)
		return
	}
	report, err := g.store.ExportObject(request.Context(), principal, request.PathValue("bucket"), query.Get("key"), version)
	if err != nil {
		g.failure(response, err)
		return
	}
	response.Header().Set("Content-Disposition", `attachment; filename="object-report.json"`)
	writeJSON(response, http.StatusOK, report)
}

func parsePositive(raw string) (uint64, error) {
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || value == 0 {
		return 0, metadata.ErrInvalid
	}
	return value, nil
}

func etagListed(header, etag string, weak bool) bool {
	for value := range strings.SplitSeq(header, ",") {
		value = strings.TrimSpace(value)
		if weak {
			value = strings.TrimPrefix(value, "W/")
		}
		if value == "*" || value == etag {
			return true
		}
	}
	return false
}

func byteRange(value string, size int64) (start, count int64, ok bool) {
	extent, valid := strings.CutPrefix(value, "bytes=")
	if !valid || size == 0 {
		return 0, 0, false
	}
	first, last, valid := strings.Cut(extent, "-")
	if !valid {
		return 0, 0, false
	}
	if first == "" {
		suffix, err := strconv.ParseUint(last, 10, 63)
		if err != nil || suffix == 0 {
			return 0, 0, false
		}
		length := min(int64(suffix), size)
		return size - length, length, true
	}
	offset, err := strconv.ParseUint(first, 10, 63)
	if err != nil || offset >= uint64(size) {
		return 0, 0, false
	}
	end := uint64(size - 1)
	if last != "" {
		parsed, err := strconv.ParseUint(last, 10, 63)
		if err != nil || parsed < offset {
			return 0, 0, false
		}
		end = min(end, parsed)
	}
	return int64(offset), int64(end - offset + 1), true
}

func (g native) deleteObject(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	query := request.URL.Query()
	var expected *uint64
	if raw := query.Get("expected_version"); raw != "" {
		version, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			g.failure(response, metadata.ErrInvalid)
			return
		}
		expected = &version
	}
	version, err := g.store.DeleteObject(request.Context(), principal, request.PathValue("bucket"), query.Get("key"), expected)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, version)
}

func (g native) listObjects(response http.ResponseWriter, request *http.Request, principal metadata.Principal) {
	limit, err := pageLimit(request)
	if err != nil {
		g.failure(response, err)
		return
	}
	query := request.URL.Query()
	history := query.Get("versions")
	if history != "" && history != "true" && history != "false" {
		g.failure(response, metadata.ErrInvalid)
		return
	}
	page, err := g.store.ListObjects(request.Context(), principal, request.PathValue("bucket"), query.Get("prefix"), query.Get("cursor"), history == "true", limit)
	if err != nil {
		g.failure(response, err)
		return
	}
	writeJSON(response, http.StatusOK, page)
}
