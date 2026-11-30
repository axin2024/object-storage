package gateway

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/metadata"
)

func TestMySQLBucketTieringAndMeasuredCosts(t *testing.T) {
	dsn := os.Getenv("OBJECT_STORAGE_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set OBJECT_STORAGE_TEST_MYSQL_DSN for tier integration")
	}
	site := newReplicaFixture(t, dsn, "north-one", "north", "tier-objects", "tier")
	ctx := t.Context()
	closeTiers, err := site.controller.OpenTiers(t.TempDir(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer closeTiers()
	server := httptest.NewServer(Handler(site.store, site.controller, slog.Default()))
	defer server.Close()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sqlRun := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	send := func(token, method, path string, input, output any, want int) ([]byte, http.Header) {
		t.Helper()
		var body io.Reader
		if input != nil {
			raw, err := json.Marshal(input)
			if err != nil {
				t.Fatal(err)
			}
			body = bytes.NewReader(raw)
		}
		request, err := http.NewRequestWithContext(ctx, method, server.URL+path, body)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		resp, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != want {
			t.Fatalf("%s %s returned %d, want %d: %s (%v)", method, path, resp.StatusCode, want, raw, err)
		}
		if output != nil {
			if err := json.Unmarshal(raw, output); err != nil {
				t.Fatal(err)
			}
		}
		return raw, resp.Header
	}
	publish := func(bucket, key string, content []byte) metadata.Version {
		t.Helper()
		size := int64(len(content))
		upload, err := site.store.BeginUpload(ctx, site.actor, bucket, key, &size)
		if err != nil {
			t.Fatal(err)
		}
		part, err := site.controller.PutPart(ctx, site.actor, upload.Key, cluster.PartInput{Number: 1, Size: size}, bytes.NewReader(content))
		if err != nil {
			t.Fatal(err)
		}
		version, err := site.controller.Complete(ctx, site.actor, upload.Key, metadata.CompletionRequest{
			Parts: []metadata.CompletionPart{{Number: 1, SHA256: part.SHA256}}})
		if err != nil {
			t.Fatal(err)
		}
		return version
	}
	token := site.token
	path := "/v1/buckets/" + site.Bucket
	reader, err := site.store.IssueCredential(ctx, site.Tenant, site.Bucket, "tier-reader", metadata.Read, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	rates := metadata.TierRateInput{Currency: "CNY", Hot: 2, Cold: 1, Restore: 2}
	var rate metadata.TierRates
	send(token, http.MethodPost, path+"/tier-rates", rates, &rate, http.StatusOK)
	sample := []byte("an eligible version with a verified cold copy")
	old := publish(site.Bucket, "records/old.dat", sample)
	recent := publish(site.Bucket, "records/recent.dat", []byte("recent"))
	protected := publish(site.Bucket, "records/protected.dat", []byte("protected"))
	sqlRun("UPDATE object_versions SET created_at=UTC_TIMESTAMP(6)-INTERVAL 31 DAY WHERE id IN (?,?)", old.ID, protected.ID)
	lock, err := site.store.SetArchiveProtection(ctx, site.actor, site.Bucket, protected.ID, metadata.ArchiveUpdate{FreezeReason: "legal preservation"})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint64{old.ID, recent.ID, protected.ID} {
		send(token, http.MethodPut, fmt.Sprintf("%s/versions/%d/tags", path, id), map[string]string{"archive": "yes"}, nil, http.StatusNoContent)
	}
	spec := metadata.TierPolicy{Prefix: "records/", Tag: "archive", Value: "yes", MinimumAgeDays: 30, Source: "hot", Target: "cold", IntervalSeconds: 3600}
	var preview metadata.TierPreview
	send(token, http.MethodPost, path+"/tier-policy/preview", spec, &preview, http.StatusOK)
	if preview.Count != 1 || preview.Bytes != old.Bytes || preview.Rate.ID != rate.ID ||
		preview.Rejections["target_protection_unverified"] != 1 || preview.Rejections["too_recent"] != 1 {
		t.Fatalf("tier preview: %+v", preview)
	}
	send(reader.Token, http.MethodPost, path+"/tier-policy/preview", spec, nil, http.StatusForbidden)
	send(token, http.MethodPost, path+"/tier-policy", spec, &preview, http.StatusOK)
	if preview.PolicyID == 0 {
		t.Fatal("published policy receipt is missing")
	}
	if err := site.store.TierSchedule(ctx); err != nil {
		t.Fatal(err)
	}
	interrupted, err := site.store.ClaimTierJob(ctx, time.Minute)
	if err != nil || interrupted.Version != old.ID {
		t.Fatalf("initial job %+v %v", interrupted, err)
	}
	// An interrupted worker never switches the active location.
	objectPath := fmt.Sprintf("%s/object?key=%s&version_id=%d", path, url.QueryEscape(old.ObjectKey), old.ID)
	read, headers := send(reader.Token, http.MethodGet, objectPath, nil, nil, http.StatusOK)
	if !bytes.Equal(read, sample) || headers.Get("X-Storage-Layer") != "hot" {
		t.Fatal("interrupted copy changed the original")
	}
	sqlRun("UPDATE storage_tier_jobs SET next_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", interrupted.ID)
	processed, err := site.controller.ProcessTierJob(ctx, time.Minute)
	if err != nil || !processed {
		t.Fatalf("restarted worker: %v %v", processed, err)
	}
	if processed, err := site.controller.ProcessTierJob(ctx, time.Minute); err != nil || processed {
		t.Fatalf("duplicate worker run: %v %v", processed, err)
	}
	var jobs []metadata.TierJob
	send(token, http.MethodGet, path+"/tier-jobs", nil, &jobs, http.StatusOK)
	if len(jobs) != 1 || jobs[0].ID != interrupted.ID || jobs[0].Attempts != 2 || jobs[0].Status != "complete" {
		t.Fatalf("jobs: %+v", jobs)
	}
	var unavailable problem
	send(reader.Token, http.MethodGet, objectPath, nil, &unavailable, http.StatusConflict)
	if unavailable.Code != "COLD_RESTORE_REQUIRED" {
		t.Fatalf("cold response: %+v", unavailable)
	}
	_, headers = send(reader.Token, http.MethodHead, objectPath, nil, nil, http.StatusOK)
	if headers.Get("X-Object-Version") != fmt.Sprint(old.ID) || headers.Get("ETag") != "\""+*old.SHA256+"\"" || headers.Get("X-Storage-Layer") != "cold" {
		t.Fatalf("same version headers: %+v", headers)
	}
	if os.Getenv("OBJECT_STORAGE_BROWSER_EXECUTABLE") != "" {
		runTierBrowser(t, server, token, reader.Token, site.Bucket)
	}
	tierPath := fmt.Sprintf("%s/versions/%d/tier", path, old.ID)
	var requested, replayed metadata.TierState
	send(reader.Token, http.MethodPost, tierPath+"/restore", map[string]int{"window_seconds": 60}, &requested, http.StatusOK)
	send(reader.Token, http.MethodPost, tierPath+"/restore", map[string]int{"window_seconds": 120}, &replayed, http.StatusOK)
	if requested.Restore == nil || replayed.Restore == nil || requested.Restore.ID != replayed.Restore.ID {
		t.Fatal("restore was duplicated")
	}
	if processed, err := site.controller.ProcessTierJob(ctx, time.Minute); err != nil || !processed {
		t.Fatalf("restore copy: %v %v", processed, err)
	}
	read, headers = send(reader.Token, http.MethodGet, objectPath, nil, nil, http.StatusOK)
	if !bytes.Equal(read, sample) || headers.Get("X-Restore-Status") != "complete" {
		t.Fatal("temporary restore did not preserve bytes")
	}
	var restored metadata.TierState
	send(reader.Token, http.MethodGet, tierPath, nil, &restored, http.StatusOK)
	if restored.Restore.AvailableUntil == nil {
		t.Fatal("restore has no window")
	}
	sqlRun("UPDATE storage_tier_jobs SET available_until=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", requested.Restore.ID)
	send(reader.Token, http.MethodGet, objectPath, nil, nil, http.StatusConflict)
	send(reader.Token, http.MethodGet, tierPath, nil, &restored, http.StatusOK)
	if restored.Restore.Status != "expired" {
		t.Fatalf("expired window: %+v", restored)
	}
	send(reader.Token, http.MethodDelete, fmt.Sprintf("%s/object?key=%s", path, url.QueryEscape(protected.ObjectKey)), nil, nil, http.StatusForbidden)
	protectedAgain, err := site.store.ArchiveProtection(ctx, site.actor, site.Bucket, protected.ID)
	if err != nil || protectedAgain.Revision != lock.Revision || protectedAgain.FrozenAt == nil {
		t.Fatalf("protected version changed: %+v %v", protectedAgain, err)
	}

	meterBucket := "tier-meter"
	if _, err := site.store.CreateBucket(ctx, site.actor, meterBucket, metadata.BucketPolicy{Replicas: 1, WriteQuorum: 1, UploadTTL: 3600}); err != nil {
		t.Fatal(err)
	}
	meterPath := "/v1/buckets/" + meterBucket
	meter := publish(meterBucket, "billable", []byte("fixed byte-time fixture"))
	send(token, http.MethodPost, meterPath+"/tier-rates", rates, &rate, http.StatusOK)
	start := time.Now().UTC().Add(-96 * time.Hour).Truncate(time.Hour)
	switchAt := start.Add(24 * time.Hour)
	end := switchAt.Add(24 * time.Hour)
	const oneGiB = 1 << 30
	sqlRun("UPDATE storage_tier_rates SET effective_at=? WHERE id=?", start, rate.ID)
	sqlRun("UPDATE object_versions SET bytes=?,created_at=? WHERE id=?", oneGiB, start, meter.ID)
	sqlRun(`INSERT INTO storage_tier_usage (version_id,bucket_id,metric,bytes,start_at,end_at)
		VALUES (?,?,'migration',?,?,?),(?,?,'cold',?,?,?),(?,?,'restore',?,?,?)`,
		meter.ID, meter.BucketID, oneGiB, switchAt, switchAt, meter.ID, meter.BucketID, oneGiB, switchAt, end,
		meter.ID, meter.BucketID, 1, switchAt, end)
	costPath := meterPath + "/tier-costs?" + url.Values{"from": {start.Format(time.RFC3339)}, "to": {end.Format(time.RFC3339)}, "currency": {"CNY"}}.Encode()
	var report metadata.TierCostReport
	send(token, http.MethodGet, costPath, nil, &report, http.StatusOK)
	costs := make(map[string]string)
	for _, row := range report.Rows {
		costs[row.Metric] = row.Amount
	}
	if costs["hot"] != "2.000000" || costs["cold"] != "1.000000" || costs["restore"] != "0.000000" || report.Totals["CNY"] != "3.000000" || report.Site != "north-one" {
		t.Fatalf("measured costs were wrong: %+v", report)
	}
	scoped, err := site.store.IssueCredential(ctx, site.Tenant, site.Bucket, "scoped-admin", metadata.Admin, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	send(reader.Token, http.MethodGet, costPath, nil, nil, http.StatusNotFound)
	send(scoped.Token, http.MethodGet, costPath, nil, nil, http.StatusNotFound)
	raw, _ := send(token, http.MethodGet, meterPath+"/tier-jobs", nil, nil, http.StatusOK)
	if strings.TrimSpace(string(raw)) != "[]" {
		t.Fatalf("bucket job isolation: %s", raw)
	}
	t.Logf("STO-01–03 & 05–06: version %d sha256=%s migration job %d retry attempt %d, restore job %d expired, site %s cost CNY %s",
		old.ID, *old.SHA256, interrupted.ID, jobs[0].Attempts, requested.Restore.ID, report.Site, report.Totals["CNY"])
}

func runTierBrowser(t *testing.T, server *httptest.Server, admin, reader, bucket string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "node", filepath.Join("..", "..", "scripts", "test-tiers-browser.cjs"))
	cmd.Env = append(os.Environ(), "OBJECT_STORAGE_TEST_URL="+server.URL,
		"OBJECT_STORAGE_TIER_ADMIN="+admin, "OBJECT_STORAGE_TIER_READER="+reader, "OBJECT_STORAGE_TIER_BUCKET="+bucket)
	raw, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("tier workbench Chrome: %v %s", err, raw)
	}
	t.Logf("tier workbench Chrome: %s", bytes.TrimSpace(raw))
}
