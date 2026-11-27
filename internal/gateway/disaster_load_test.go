package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/axin2024/object-storage/internal/client"
	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/metadata"
)

const (
	drBaselineVersions = 100_000
	drLargeVersions    = 320
	drLargeBytes       = 64 << 20
	drBaselineBytes    = int64(drLargeVersions * drLargeBytes)
	drLiveBytes        = 10 << 20
	drWarmupSeconds    = 20
	drSampleSeconds    = 90
	drLinkBits         = 1_000_000_000
)

type drLabRequest struct {
	Site      string    `json:"site"`
	Method    string    `json:"method"`
	Path      string    `json:"path"`
	Status    int       `json:"status"`
	ElapsedMS float64   `json:"elapsed_ms"`
	Ended     time.Time `json:"ended_utc"`
	Active    int64     `json:"active_requests"`
}

type drLabCommit struct {
	Sequence  uint64     `json:"source_seq"`
	Opened    time.Time  `json:"source_started_utc"`
	Published *time.Time `json:"source_committed_utc"`
	Mirrored  *time.Time `json:"standby_committed_utc"`
	LagMS     float64    `json:"lag_ms"`
	Size      int64      `json:"bytes"`
	Error     string     `json:"error,omitempty"`
}

type drLabStatus struct {
	http.ResponseWriter
	code int
}

func (w *drLabStatus) WriteHeader(code int) {
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}

type drLabTrace struct {
	active atomic.Int64
	sample atomic.Bool
	mu     sync.Mutex
	rows   []drLabRequest
}

func (trace *drLabTrace) wrap(site string, handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !trace.sample.Load() {
			handler.ServeHTTP(w, r)
			return
		}
		active := trace.active.Add(1)
		defer trace.active.Add(-1)
		start := time.Now()
		res := &drLabStatus{ResponseWriter: w, code: 200}
		handler.ServeHTTP(res, r)
		ended := time.Now()
		event := drLabRequest{Site: site, Method: r.Method, Path: r.URL.Path, Status: res.code, ElapsedMS: drMillis(ended.Sub(start)), Ended: ended.UTC(), Active: active}
		trace.mu.Lock()
		trace.rows = append(trace.rows, event)
		trace.mu.Unlock()
	})
}

func drMillis(duration time.Duration) float64 { return float64(duration.Microseconds()) / 1000 }

func drDataset(index int, bytesPerObject int) []byte {
	seed := sha256.Sum256(fmt.Appendf(nil, "object-storage-dr-lab-payload-%d", index))
	return bytes.Repeat(seed[:], bytesPerObject/len(seed))
}

func TestMySQLDisasterReplicationLoad(t *testing.T) {
	reportPath := os.Getenv("OBJECT_STORAGE_DR_LOAD_REPORT")
	if reportPath == "" {
		t.Skip("use scripts/test-mysql.ps1 -Scenario DisasterLoad to run the 20 GiB profile")
	}
	ctx := t.Context()
	dsnA, dsnB := os.Getenv("OBJECT_STORAGE_TEST_MYSQL_DSN"), os.Getenv("OBJECT_STORAGE_TEST_PEER_DSN")
	if dsnA == "" || dsnB == "" || dsnA == dsnB {
		t.Fatal("expected two fresh, unique MySQL test schemas")
	}
	a := newReplicaFixtureWithCapacity(t, dsnA, "north-one", "north", "load-source", "capacity", 25<<30)
	b := newReplicaFixtureWithCapacity(t, dsnB, "south-one", "south", "load-standby", "capacity", 25<<30)
	t.Logf("source and standby node data are on drive %s; executing a %d bit/s capped loopback TCP link", filepath.VolumeName(a.root), drLinkBits)
	if filepath.VolumeName(a.root) != filepath.VolumeName(b.root) {
		t.Fatal("expected both isolated fixtures on the prepared volume")
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	trace := &drLabTrace{}
	serverA := httptest.NewServer(trace.wrap(a.ID, Handler(a.store, a.controller, logger)))
	defer serverA.Close()
	serverB := httptest.NewServer(trace.wrap(b.ID, Handler(b.store, b.controller, logger)))
	defer serverB.Close()
	link := newPacedLink(t, serverB.Listener.Addr(), drLinkBits/8)
	writer, err := client.New(serverA.URL, a.token)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := client.New(serverB.URL, b.token)
	if err != nil {
		t.Fatal(err)
	}
	sender, err := cluster.NewReplicationSender(a.controller, link.Origin())
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	offerA, err := a.store.PrepareReplicationPair(ctx, a.actor, a.Bucket, metadata.ReplicationPairInput{Peer: b.SiteBucket, Role: "primary", Hash: "sha256"})
	if err != nil {
		t.Fatal(err)
	}
	offerB, err := b.store.PrepareReplicationPair(ctx, b.actor, b.Bucket, metadata.ReplicationPairInput{Peer: a.SiteBucket, Role: "standby", Hash: "sha256"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.ConfirmReplicationPair(ctx, a.actor, a.Bucket, offerB.Ticket, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := b.store.ConfirmReplicationPair(ctx, b.actor, b.Bucket, offerA.Ticket, 1); err != nil {
		t.Fatal(err)
	}
	write := func(ctx context.Context, key string, raw []byte) (metadata.Version, error) {
		size := int64(max(1, len(raw)))
		return writer.Upload(ctx, a.Bucket, key, bytes.NewReader(raw), int64(len(raw)), client.UploadOptions{PartSize: size, WriteEpoch: 1})
	}
	const emptyKey = "baseline/empty-history"
	emptyA, err := write(ctx, emptyKey, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Log("published empty-version anchor, copying the 20 GiB baseline")
	bootstrapStart := time.Now()
	bootstrapLag, err := drBootstrap(ctx, t, a, sender, write)
	if err != nil {
		t.Fatal(err)
	}
	ruleB, err := b.store.ReplicationRule(ctx, b.actor, b.Bucket)
	if err != nil || bootstrapLag.Acknowledged != drLargeVersions+1 || ruleB.Checkpoint != drLargeVersions+1 {
		t.Fatalf("baseline complete: source=%+v target=%+v err=%v", bootstrapLag, ruleB, err)
	}
	emptyB, err := b.store.Object(ctx, b.actor, b.Bucket, emptyKey, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := seedEmptyHistory(ctx, dsnA, drBaselineVersions, bootstrapLag, emptyA); err != nil {
		t.Fatal(err)
	}
	if err := seedEmptyHistory(ctx, dsnB, drBaselineVersions, ruleB, emptyB.Version); err != nil {
		t.Fatal(err)
	}
	dbVersion, primaryDisk := drReadBaseline(t, dsnA, a, bootstrapLag)
	peerVersion, standbyDisk := drReadBaseline(t, dsnB, b, ruleB)
	for _, i := range []int{1, drLargeVersions / 2, drLargeVersions} {
		key := fmt.Sprintf("baseline/payload-%04d", i)
		want := sha256.Sum256(drDataset(i, drLargeBytes))
		for _, site := range []struct {
			api    *client.Client
			bucket string
		}{{writer, a.Bucket}, {reader, b.Bucket}} {
			digest, length, err := site.api.Download(ctx, site.bucket, key, 0, io.Discard)
			if err != nil || length != drLargeBytes || digest != fmt.Sprintf("%x", want) {
				t.Fatalf("%s sample %s did not match bytes: %d %s %v", site.bucket, key, length, digest, err)
			}
		}
	}
	t.Logf("verified baseline: versions_each=%d physical_bytes_primary=%d physical_bytes_standby=%d bootstrap_seconds=%.3f",
		drBaselineVersions, primaryDisk, standbyDisk, time.Since(bootstrapStart).Seconds())
	bootstrapMS := drMillis(time.Since(bootstrapStart))
	trace.sample.Store(true)
	dataForward := link.forward.size.Load()
	dataBackward := link.backward.size.Load()
	start := time.Now()
	rows, final, runErr := drApplyLiveTraffic(ctx, t, a, sender, write, start)
	trace.sample.Store(false)
	trace.mu.Lock()
	requests := slices.Clone(trace.rows)
	trace.mu.Unlock()
	mirrored := make(map[uint64]time.Time)
	for _, req := range requests {
		if req.Site != b.ID || req.Method != "POST" || req.Status != http.StatusOK || !strings.HasSuffix(req.Path, "/commit") {
			continue
		}
		elements := strings.Split(req.Path, "/")
		sequence, err := strconv.ParseUint(elements[len(elements)-2], 10, 64)
		if err == nil {
			mirrored[sequence] = req.Ended
		}
	}
	var lags []float64
	rejected, timeouts := 0, 0
	for i := range rows {
		at, ok := mirrored[rows[i].Sequence]
		if ok && rows[i].Published != nil {
			rows[i].Mirrored = &at
			rows[i].LagMS = drMillis(at.Sub(*rows[i].Published))
		}
		if i >= drWarmupSeconds {
			switch {
			case rows[i].Error != "":
				rejected++
			case rows[i].Mirrored == nil:
				timeouts++
			default:
				lags = append(lags, rows[i].LagMS)
			}
		}
	}
	slices.Sort(lags)
	var p95 float64
	if len(lags) > 0 {
		p95 = lags[(95*len(lags)+99)/100-1]
	}
	var maxConcurrent int64
	httpFailures := 0
	for _, request := range requests {
		maxConcurrent = max(maxConcurrent, request.Active)
		if request.Status >= 400 {
			httpFailures++
		}
	}
	report := map[string]any{
		"format": "object-storage/dr-load-v1", "run_started_utc": start.UTC(), "go_version": runtime.Version(), "goos": runtime.GOOS,
		"goarch": runtime.GOARCH, "logical_cpus": runtime.NumCPU(), "mysql_source_version": dbVersion, "mysql_standby_version": peerVersion,
		"topology":                            "two gateways and two storage roots, distinct MySQL schemas in one MySQL instance; full-duplex paced loopback TCP proxy",
		"link_bits_per_second_each_direction": drLinkBits, "bytes_forward": link.forward.size.Load() - dataForward, "bytes_backward": link.backward.size.Load() - dataBackward,
		"baseline_versions_each": drBaselineVersions, "baseline_source_and_peer_api_versions_each": drLargeVersions + 1,
		"baseline_seeded_empty_versions_each": drBaselineVersions - drLargeVersions - 1,
		"baseline_application_bytes_each":     drBaselineBytes, "source_disk_bytes": primaryDisk, "standby_disk_bytes": standbyDisk,
		"baseline_preparation_ms": bootstrapMS, "warmup_seconds": drWarmupSeconds, "sample_seconds": drSampleSeconds,
		"target_write_bytes_per_second": drLiveBytes, "sample_bytes_published": (drSampleSeconds - rejected) * drLiveBytes,
		"successful": len(lags), "rejected": rejected, "timed_out": timeouts, "p95_replication_lag_ms": p95,
		"max_concurrent_requests": maxConcurrent, "http_failures": httpFailures, "final_checkpoint": final.Acknowledged,
		"versions": rows, "http_requests": requests,
	}
	if runErr != nil {
		report["run_error"] = runErr.Error()
	}
	body, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(reportPath, append(body, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("warmup=%ds sample=%ds successful=%d rejected=%d timeouts=%d p95_ms=%.3f final_checkpoint=%d http_requests=%d concurrency=%d",
		drWarmupSeconds, drSampleSeconds, len(lags), rejected, timeouts, p95, final.Acknowledged, len(requests), maxConcurrent)
	if runErr != nil || rejected != 0 || timeouts != 0 || len(lags) != drSampleSeconds || p95 > 60_000 || httpFailures != 0 {
		t.Fatalf("disaster profile did not meet the completion and 60 second p95 gates: run error=%v", runErr)
	}
}

type drWrite func(context.Context, string, []byte) (metadata.Version, error)

func drBootstrap(ctx context.Context, t *testing.T, a replicaFixture, sender *cluster.ReplicationSender, write drWrite) (metadata.ReplicationRule, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan int)
	results := make(chan error, 4)
	for range cap(results) {
		go func() {
			for index := range jobs {
				key := fmt.Sprintf("baseline/payload-%04d", index)
				if _, err := write(ctx, key, drDataset(index, drLargeBytes)); err != nil {
					results <- fmt.Errorf("%s: %w", key, err)
					cancel()
					return
				}
			}
			results <- nil
		}()
	}
	go func() {
		defer close(jobs)
		for index := 1; index <= drLargeVersions; index++ {
			select {
			case jobs <- index:
			case <-ctx.Done():
				return
			}
		}
	}()
	var rule metadata.ReplicationRule
	var failure error
	for rule.Acknowledged < drLargeVersions+1 && ctx.Err() == nil {
		past := rule.Acknowledged
		rule, failure = sender.Copy(ctx, a.actor, a.Bucket, 8)
		if failure != nil {
			cancel()
			break
		}
		if rule.Acknowledged/64 > past/64 {
			t.Logf("baseline copied: %d/%d versions", rule.Acknowledged, drLargeVersions+1)
		}
		if past == rule.Acknowledged && !drWait(ctx, time.Now().Add(100*time.Millisecond)) {
			break
		}
	}
	for range cap(results) {
		failure = errors.Join(failure, <-results)
	}
	return rule, failure
}

func drReadBaseline(t *testing.T, dsn string, site replicaFixture, rule metadata.ReplicationRule) (string, int64) {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version string
	var count, total, high int64
	if err := db.QueryRowContext(t.Context(), `SELECT VERSION(),COUNT(*),SUM(bytes),MAX(bucket_sequence) FROM object_versions
		WHERE tenant_id=? AND bucket_id=?`, rule.TenantID, rule.BucketID).Scan(&version, &count, &total, &high); err != nil {
		t.Fatal(err)
	}
	var disk int64
	err = filepath.WalkDir(filepath.Join(site.root, "blocks"), func(_ string, dir fs.DirEntry, err error) error {
		if err != nil || dir.IsDir() {
			return err
		}
		file, err := dir.Info()
		if err != nil {
			return err
		}
		disk += file.Size()
		return nil
	})
	if err != nil || count != drBaselineVersions || high != drBaselineVersions || total != drBaselineBytes || disk != drBaselineBytes {
		t.Fatalf("%s baseline counts: versions=%d sequence=%d logical=%d physical=%d err=%v", site.ID, count, high, total, disk, err)
	}
	return version, disk
}

func drApplyLiveTraffic(ctx context.Context, t *testing.T, source replicaFixture, sender *cluster.ReplicationSender, write drWrite, start time.Time) ([]drLabCommit, metadata.ReplicationRule, error) {
	t.Helper()
	const total = drWarmupSeconds + drSampleSeconds
	ctx, cancel := context.WithTimeout(ctx, (total+120)*time.Second)
	defer cancel()
	done := make(chan struct{})
	published := make(chan []drLabCommit, 1)
	go func() {
		defer close(done)
		rows := make([]drLabCommit, total)
		for i := range rows {
			rows[i].Sequence = uint64(drBaselineVersions + i + 1)
			rows[i].Size = drLiveBytes
			if !drWait(ctx, start.Add(time.Duration(i)*time.Second)) {
				rows[i].Error = ctx.Err().Error()
				continue
			}
			rows[i].Opened = time.Now().UTC()
			version, err := write(ctx, fmt.Sprintf("steady/payload-%04d", i+1), drDataset(drLargeVersions+i+1, drLiveBytes))
			if err == nil {
				rows[i].Published = &version.CreatedAt
			} else {
				rows[i].Error = err.Error()
				cancel()
			}
		}
		published <- rows
	}()
	var rule metadata.ReplicationRule
	var err error
	for ctx.Err() == nil && rule.Acknowledged < drBaselineVersions+total {
		past := rule.Acknowledged
		rule, err = sender.Copy(ctx, source.actor, source.Bucket, 8)
		if err != nil {
			cancel()
			break
		}
		if past == rule.Acknowledged && !drWait(ctx, time.Now().Add(75*time.Millisecond)) {
			break
		}
	}
	<-done
	rows := <-published
	if err == nil && rule.Acknowledged != drBaselineVersions+total {
		err = fmt.Errorf("stopped at %d acknowledged: %w", rule.Acknowledged, ctx.Err())
	}
	return rows, rule, err
}

func drWait(ctx context.Context, target time.Time) bool {
	wait := time.NewTimer(time.Until(target))
	defer wait.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-wait.C:
		return ctx.Err() == nil
	}
}
