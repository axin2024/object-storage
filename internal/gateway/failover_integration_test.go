package gateway

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/metadata"
)

func TestMySQLFailoverFrom100AndReverse104WithWriteEpochs(t *testing.T) {
	primaryDSN, peerDSN := os.Getenv("OBJECT_STORAGE_TEST_MYSQL_DSN"), os.Getenv("OBJECT_STORAGE_TEST_PEER_DSN")
	if primaryDSN == "" || peerDSN == "" {
		t.Skip("set two isolated MySQL DSNs to test failover")
	}
	if primaryDSN == peerDSN || peerDSN == os.Getenv("OBJECT_STORAGE_TEST_UPGRADE_DSN") {
		t.Fatal("expected two independent site databases")
	}
	a := newReplicaFixture(t, primaryDSN, "north-one", "north", "continuity-source", "continuity")
	b := newReplicaFixture(t, peerDSN, "south-one", "south", "continuity-standby", "continuity")
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	handlerA, handlerB := Handler(a.store, a.controller, logger), Handler(b.store, b.controller, logger)
	serverA, serverB := httptest.NewServer(handlerA), httptest.NewServer(handlerB)
	t.Cleanup(serverA.Close)
	t.Cleanup(serverB.Close)
	if os.Getenv("OBJECT_STORAGE_DR_BROWSER_SCRIPT") != "" {
		const bucket = "v3-browser-files"
		if _, err := a.store.CreateBucket(ctx, a.actor, bucket, metadata.BucketPolicy{Replicas: 1, WriteQuorum: 1, UploadTTL: 3600}); err != nil {
			t.Fatal(err)
		}
		reviewer, err := a.store.IssueCredential(ctx, a.Tenant, bucket, "browser-reviewer", metadata.Admin, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := a.store.IssueCredential(ctx, a.Tenant, bucket, "browser-reader", metadata.Read, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		runDRBrowser(t, "objects", serverA, a.token, 0,
			"OBJECT_STORAGE_BROWSER_BUCKET="+bucket, "OBJECT_STORAGE_BROWSER_REVIEWER="+reviewer.Token,
			"OBJECT_STORAGE_BROWSER_READER="+reader.Token)
		sites, err := json.Marshal([2]metadata.SiteBucket{a.SiteBucket, b.SiteBucket})
		if err != nil {
			t.Fatal(err)
		}
		runDRBrowser(t, "pairing", serverA, a.token, 0,
			"OBJECT_STORAGE_BROWSER_PEER_ORIGIN="+serverB.URL,
			"OBJECT_STORAGE_BROWSER_PEER_TOKEN="+b.token, "OBJECT_STORAGE_BROWSER_PAIRING_SITES="+string(sites))
	} else {
		offerA, err := a.store.PrepareReplicationPair(ctx, a.actor, a.Bucket,
			metadata.ReplicationPairInput{Peer: b.SiteBucket, Role: "primary", Hash: "sha256"})
		if err != nil {
			t.Fatal(err)
		}
		offerB, err := b.store.PrepareReplicationPair(ctx, b.actor, b.Bucket,
			metadata.ReplicationPairInput{Peer: a.SiteBucket, Role: "standby", Hash: "sha256"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.store.ConfirmReplicationPair(ctx, a.actor, a.Bucket, offerB.Ticket, 1); err != nil {
			t.Fatal(err)
		}
		if _, err := b.store.ConfirmReplicationPair(ctx, b.actor, b.Bucket, offerA.Ticket, 1); err != nil {
			t.Fatal(err)
		}
	}
	primary, err := a.store.ReplicationProgress(ctx, a.actor, a.Bucket)
	if err != nil {
		t.Fatal(err)
	}
	standby, err := b.store.ReplicationProgress(ctx, b.actor, b.Bucket)
	if err != nil {
		t.Fatal(err)
	}
	if primary.Rule.ID != standby.Rule.ID || primary.Rule.PairedAt == nil || standby.Rule.PairedAt == nil ||
		primary.Rule.Local != a.SiteBucket || primary.Rule.Peer != b.SiteBucket || primary.Rule.Role != "primary" ||
		standby.Rule.Local != b.SiteBucket || standby.Rule.Peer != a.SiteBucket || standby.Rule.Role != "standby" ||
		primary.Rule.Revision != 2 || standby.Rule.Revision != 2 || primary.Rule.WriteEpoch != 1 || standby.Rule.WriteEpoch != 1 {
		t.Fatal("paired rules did not match both sites, directions, revisions and epochs")
	}
	const object = "journal/current.bin"
	uploadPart := func(writeCtx context.Context, site replicaFixture, data []byte) (metadata.Upload, metadata.CompletionRequest) {
		t.Helper()
		upload, err := site.store.BeginUpload(writeCtx, site.actor, site.Bucket, object, nil)
		if err != nil {
			t.Fatal(err)
		}
		part, err := site.controller.PutPart(writeCtx, site.actor, upload.Key,
			cluster.PartInput{Number: 1, Size: int64(len(data))}, bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		return upload, metadata.CompletionRequest{Parts: []metadata.CompletionPart{{Number: 1, SHA256: part.SHA256}}}
	}
	write := func(site replicaFixture, epoch uint64, value int) {
		t.Helper()
		writeCtx := metadata.WithWriteEpoch(ctx, epoch)
		upload, manifest := uploadPart(writeCtx, site, fmt.Appendf(nil, "journal record %03d", value))
		if _, err := site.controller.Complete(writeCtx, site.actor, upload.Key, manifest); err != nil {
			t.Fatal(err)
		}
	}
	for number := 1; number <= 104; number++ {
		write(a, 1, number)
	}
	open, oldManifest := uploadPart(metadata.WithWriteEpoch(ctx, 1), a, []byte("old source in-flight"))
	copyTo := func(source replicaFixture, targetURL string, limit int) (metadata.ReplicationRule, error) {
		t.Helper()
		sender, err := cluster.NewReplicationSender(source.controller, targetURL)
		if err != nil {
			t.Fatal(err)
		}
		defer sender.Close()
		return sender.Copy(ctx, source.actor, source.Bucket, limit)
	}
	rule, err := copyTo(a, serverB.URL, 100)
	if err != nil || rule.LocalSequence != 104 || rule.Acknowledged != 100 {
		t.Fatalf("initial fault boundary: %+v %v", rule, err)
	}

	client := &http.Client{Timeout: 30 * time.Second}
	exchange := func(server *httptest.Server, site replicaFixture, method, path, key string, epoch uint64, input any, want int, output any) []byte {
		t.Helper()
		raw, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, method, server.URL+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+site.token)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		if epoch != 0 {
			req.Header.Set("X-Write-Epoch", fmt.Sprint(epoch))
		}
		start := time.Now()
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != want {
			t.Fatalf("%s %s got %d want %d: %s (%v)", method, path, res.StatusCode, want, body, err)
		}
		if output != nil {
			if err := json.Unmarshal(body, output); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("site=%s method=%s path=%s status=%d duration_ms=%.2f", site.ID, method, path, want,
			float64(time.Since(start).Microseconds())/1000)
		return body
	}
	pathA, pathB := "/v1/buckets/"+a.Bucket, "/v1/buckets/"+b.Bucket
	build := func(server *httptest.Server, site replicaFixture, path string, checkpoint uint64) metadata.RecoveryPoint {
		t.Helper()
		var point metadata.RecoveryPoint
		exchange(server, site, http.MethodPost, path+"/recovery-points", "", 0,
			map[string]uint64{"checkpoint_seq": checkpoint}, http.StatusAccepted, &point)
		exchange(server, site, http.MethodPost, fmt.Sprintf("%s/recovery-points/%d/verify", path, point.ID), "", 0,
			map[string]int{"verified_seq": 0, "limit": 128}, http.StatusOK, &point)
		return point
	}
	before := build(serverB, b, pathB, 100)
	pointPath := fmt.Sprintf("%s/recovery-points/%d", pathB, before.ID)
	var preview metadata.FailoverPreview
	exchange(serverB, b, http.MethodPost, pointPath+"/preview", "", 0,
		map[string]uint64{"known_source_high_water": 104}, http.StatusOK, &preview)
	if preview.CanPromote || preview.IsolationVerified || preview.ConfirmedReadable != 100 || !slices.Equal(preview.Gap, []uint64{101, 104}) {
		t.Fatalf("read-only recovery without isolation proof: %+v", preview)
	}
	if os.Getenv("OBJECT_STORAGE_DR_BROWSER_SCRIPT") != "" {
		var pending metadata.RecoveryPoint
		exchange(serverB, b, http.MethodPost, pathB+"/recovery-points", "", 0,
			map[string]uint64{"checkpoint_seq": 99}, http.StatusAccepted, &pending)
		runDRBrowser(t, "standby", serverB, b.token, before.ID,
			fmt.Sprintf("OBJECT_STORAGE_BROWSER_PENDING_POINT=%d", pending.ID))
	}
	exchange(serverB, b, http.MethodPost, pointPath+"/promote", "no-proof", 0,
		metadata.PromoteInput{Epoch: 1, Isolation: "unverified", Gap: []uint64{101, 104}}, http.StatusConflict, nil)
	var malformed problem
	exchange(serverB, b, http.MethodPost, pointPath+"/promote", "missing-gap", 0,
		metadata.PromoteInput{Epoch: 1, Isolation: "unverified"}, http.StatusUnprocessableEntity, &malformed)
	if malformed.Field != "accepted_gap" {
		t.Fatalf("invalid request field: %+v", malformed)
	}
	// Stage a tier migration for sequence 104 while only 100 is acknowledged.
	newest, err := a.store.Object(ctx, a.actor, a.Bucket, object, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	tierCtx := metadata.WithWriteEpoch(ctx, 1)
	if err := a.store.SetTierTags(tierCtx, a.actor, a.Bucket, newest.ID, map[string]string{"segment": "latest"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.TierRates(tierCtx, a.actor, a.Bucket, &metadata.TierRateInput{Currency: "CNY", Hot: 2, Cold: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.TierPolicy(tierCtx, a.actor, a.Bucket, metadata.TierPolicy{
		Prefix: "journal/", Tag: "segment", Value: "latest", Source: "hot", Target: "cold", IntervalSeconds: 3600,
	}, true); err != nil {
		t.Fatal(err)
	}
	if err := a.store.TierSchedule(ctx); err != nil {
		t.Fatal(err)
	}
	migration, err := a.store.ClaimTierJob(ctx, time.Minute)
	if err != nil || migration.Version != newest.ID {
		t.Fatalf("tier migration admission: %+v %v", migration, err)
	}
	if copied, err := a.store.FinishTierJob(ctx, migration, metadata.NewTierLocation()); err != nil || copied {
		t.Fatalf("tier switch before replica acknowledgement: %v %v", copied, err)
	}
	jobs, err := a.store.TierJobs(ctx, a.actor, a.Bucket, 0, 10)
	if err != nil || len(jobs) != 1 || jobs[0].Reason == nil || *jobs[0].Reason != "replica_lag" {
		t.Fatalf("replica lag receipt: %+v %v", jobs, err)
	}
	db, err := sql.Open("mysql", primaryDSN)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, "UPDATE storage_tier_jobs SET next_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", migration.ID)
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	migration, err = a.store.ClaimTierJob(ctx, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var firstFence metadata.FailoverReceipt
	exchange(serverA, a, http.MethodPost, pathA+"/replication/fence", "isolate-a", 0,
		metadata.FenceInput{Epoch: 1, Reason: "simulated network loss after sequence 104"}, http.StatusOK, &firstFence)
	if copied, err := a.store.FinishTierJob(ctx, migration, metadata.NewTierLocation()); err != nil || copied {
		t.Fatalf("tier switch after old writer fenced: %v %v", copied, err)
	}
	jobs, err = a.store.TierJobs(ctx, a.actor, a.Bucket, 0, 10)
	if err != nil || len(jobs) != 1 || jobs[0].Reason == nil || *jobs[0].Reason != "write_epoch_changed" {
		t.Fatalf("old writer tier receipt: %+v %v", jobs, err)
	}
	readBeforeCutover := exchange(serverA, a, http.MethodGet, pathA+"/object?key="+object, "", 0, nil, http.StatusOK, nil)
	if string(readBeforeCutover) != "journal record 104" {
		t.Fatalf("old tier still readable before cutover: %q", readBeforeCutover)
	}
	t.Logf("STO-04: tier job %d at version %d blocked first by receiver checkpoint 100 and then the fence; original bytes remained available", migration.ID, newest.ID)
	serverA.Close()
	exchange(serverB, b, http.MethodPost, pointPath+"/preview", "", 0,
		map[string]string{"isolation_receipt": firstFence.Isolation}, http.StatusOK, &preview)
	if !preview.CanPromote || !preview.IsolationVerified || !slices.Equal(preview.Gap, []uint64{101, 104}) {
		t.Fatalf("durably isolated source at 104: %+v", preview)
	}
	var promoted, replay metadata.FailoverReceipt
	input := metadata.PromoteInput{Epoch: 1, Isolation: firstFence.Isolation, Gap: []uint64{101, 104}}
	exchange(serverB, b, http.MethodPost, pointPath+"/promote", "promote-b", 0, input, http.StatusOK, &promoted)
	exchange(serverB, b, http.MethodPost, pointPath+"/promote", "promote-b", 0, input, http.StatusOK, &replay)
	input.Gap = []uint64{101, 103}
	exchange(serverB, b, http.MethodPost, pointPath+"/promote", "promote-b", 0, input, http.StatusConflict, nil)
	if promoted.ID != replay.ID || promoted.Epoch != 2 || promoted.Checkpoint != 100 || promoted.Owner != b.ID || promoted.SourceHigh != 104 {
		t.Fatalf("promotion: %+v / replay %+v", promoted, replay)
	}
	var page metadata.RecoveryEntryPage
	exchange(serverB, b, http.MethodGet, pointPath+"?limit=128", "", 0, nil, http.StatusOK, &page)
	if len(page.Entries) != 100 || page.Entries[99].Sequence != 100 {
		t.Fatalf("the recovery point must only show up to 100: checkpoint=%d entries=%d", page.Point.Checkpoint, len(page.Entries))
	}
	serverA = httptest.NewServer(handlerA)
	t.Cleanup(serverA.Close)
	var stale problem
	exchange(serverA, a, http.MethodPost, "/v1/uploads/"+open.Key+"/complete", "", 1, oldManifest, http.StatusConflict, &stale)
	if stale.Code != "WRITE_EPOCH_CONFLICT" {
		t.Fatalf("old upload after reconnect: %+v", stale)
	}
	var rejoined metadata.FailoverReceipt
	exchange(serverA, a, http.MethodPost, pathA+"/replication/rejoin", "join-a", 0,
		metadata.RejoinInput{Epoch: 1, Promotion: promoted.Promotion}, http.StatusOK, &rejoined)
	if rejoined.Epoch != 2 || rejoined.Checkpoint != 104 || rejoined.Owner != b.ID {
		t.Fatalf("rejoined old writer: %+v", rejoined)
	}
	exchange(serverA, a, http.MethodPost, pathA+"/uploads", "", 2,
		map[string]string{"object_key": "journal/rejected"}, http.StatusConflict, &stale)
	current := exchange(serverA, a, http.MethodGet, pathA+"/object?key="+object, "", 0, nil, http.StatusOK, nil)
	if string(current) != "journal record 100" {
		t.Fatalf("old source exposed quarantined data: %q", current)
	}
	write(b, 2, 105)
	write(b, 2, 106)
	rule, err = copyTo(b, serverA.URL, 1)
	if err != nil || rule.Acknowledged != 105 {
		t.Fatalf("initial reverse checkpoint: %+v %v", rule, err)
	}
	var interrupted atomic.Bool
	reverse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/106/parts/1") && interrupted.CompareAndSwap(false, true) {
			_, _ = io.CopyN(io.Discard, r.Body, 4)
			panic(http.ErrAbortHandler)
		}
		handlerA.ServeHTTP(w, r)
	}))
	t.Cleanup(reverse.Close)
	if rule, err := copyTo(b, reverse.URL, 1); err == nil || rule.Acknowledged != 105 || !interrupted.Load() {
		t.Fatalf("reverse link did not stop at persisted checkpoint 105: %+v %v", rule, err)
	}
	reverse.Close()
	rule, err = copyTo(b, serverA.URL, 5)
	if err != nil || rule.Acknowledged != 106 {
		t.Fatalf("reverse resumed at checkpoint 106: %+v %v", rule, err)
	}
	for range 2 {
		if rule, err := copyTo(b, serverA.URL, 5); err != nil || rule.Acknowledged != 106 {
			t.Fatalf("reverse replay: %+v %v", rule, err)
		}
	}
	sourcePoint, standbyPoint := build(serverB, b, pathB, 106), build(serverA, a, pathA, 106)
	if sourcePoint.Manifest != standbyPoint.Manifest || standbyPoint.Objects != 102 || sourcePoint.Objects != 102 {
		t.Fatalf("reverse histories differ: %+v / %+v", sourcePoint, standbyPoint)
	}
	var secondFence, returned, joinB metadata.FailoverReceipt
	exchange(serverB, b, http.MethodPost, pathB+"/replication/fence", "isolate-b", 0,
		metadata.FenceInput{Epoch: 2, Reason: "planned return after reverse catch-up"}, http.StatusOK, &secondFence)
	catchUp := secondFence.CatchUp
	if firstFence.CatchUp != nil || catchUp == nil || catchUp.Checkpoint != 106 || !catchUp.StartedAt.Equal(promoted.At) ||
		catchUp.At.Before(catchUp.StartedAt) || catchUp.At.After(secondFence.At) ||
		catchUp.ElapsedMS != catchUp.At.Sub(catchUp.StartedAt).Milliseconds() {
		t.Fatalf("caught-up checkpoint and timing: %+v", catchUp)
	}
	exchange(serverA, a, http.MethodPost, fmt.Sprintf("%s/recovery-points/%d/promote", pathA, standbyPoint.ID), "return-a", 0,
		metadata.PromoteInput{Epoch: 2, Isolation: secondFence.Isolation, Gap: []uint64{}}, http.StatusOK, &returned)
	exchange(serverB, b, http.MethodPost, pathB+"/replication/rejoin", "join-b", 0,
		metadata.RejoinInput{Epoch: 2, Promotion: returned.Promotion}, http.StatusOK, &joinB)
	if returned.Epoch != 3 || returned.Checkpoint != 106 || returned.Owner != a.ID || len(returned.Gap) != 0 || joinB.Epoch != 3 {
		t.Fatalf("return: %+v / %+v", returned, joinB)
	}
	var reports []metadata.FailoverReceipt
	exchange(serverB, b, http.MethodGet, pathB+"/replication/exercises", "", 0, nil, http.StatusOK, &reports)
	if len(reports) != 3 || reports[2].ID != promoted.ID || !slices.Equal(reports[2].Gap, []uint64{101, 104}) ||
		reports[1].CatchUp == nil || *reports[1].CatchUp != *catchUp {
		t.Fatalf("persisted exercise report: %+v", reports)
	}
	var localVersion, peerVersion metadata.Version
	versionTail := "/replication/versions/106?pair=" + rule.ID + "&site="
	exchange(serverA, a, http.MethodGet, pathA+versionTail+a.ID, "", 0, nil, http.StatusOK, &localVersion)
	exchange(serverB, b, http.MethodGet, pathB+versionTail+b.ID, "", 0, nil, http.StatusOK, &peerVersion)
	if localVersion.ID == peerVersion.ID || localVersion.ObjectKey != object || peerVersion.ObjectKey != object ||
		localVersion.SHA256 == nil || peerVersion.SHA256 == nil || *localVersion.SHA256 != *peerVersion.SHA256 {
		t.Fatalf("expected two site-local IDs for the same recovery version: %+v %+v", localVersion, peerVersion)
	}
	exchange(serverA, a, http.MethodGet, pathA+versionTail+b.ID, "", 0, nil, http.StatusNotFound, nil)
	exchange(serverA, a, http.MethodGet, pathA+"/replication/versions/103?pair="+rule.ID+"&site="+a.ID, "", 0, nil, http.StatusNotFound, nil)
	exchange(serverA, b, http.MethodGet, pathA+versionTail+a.ID, "", 0, nil, http.StatusUnauthorized, nil)
	write(a, 3, 107)
	rule, err = copyTo(a, serverB.URL, 1)
	if err != nil || rule.Acknowledged != 107 {
		t.Fatalf("original site writes and replicates after planned return: %+v %v", rule, err)
	}
	runDRBrowser(t, "returned", serverB, b.token, sourcePoint.ID)
	if os.Getenv("OBJECT_STORAGE_DR_BROWSER_SCRIPT") != "" {
		runExerciseVersionBrowser(t, a, b, logger, standbyPoint.ID, localVersion, peerVersion)
	}
	t.Logf("exercise_id=%d point=%d complete=100 source_high=104 gap=%v epoch=2 duration_ms=%d reverse_before=105 reverse_after=106 returned_epoch=3 returned_checkpoint=106 manifests_sha256=%s verified_versions_each=102 post_return_checkpoint=%d",
		promoted.ID, before.ID, promoted.Gap, promoted.ElapsedMS, standbyPoint.Manifest, rule.Acknowledged)
}

func runExerciseVersionBrowser(t *testing.T, a, b replicaFixture, logger *slog.Logger, point uint64, local, peer metadata.Version) {
	t.Helper()
	serverA, serverB := httptest.NewUnstartedServer(nil), httptest.NewUnstartedServer(nil)
	t.Cleanup(serverA.Close)
	t.Cleanup(serverB.Close)
	sender, err := cluster.NewReplicationSender(a.controller, "http://"+serverB.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sender.Close)
	serverA.Config.Handler = HandlerWithReplication(a.store, a.controller, logger, sender)
	serverB.Config.Handler = Handler(b.store, b.controller, logger)
	serverA.Start()
	serverB.Start()
	reviewer, err := a.store.IssueCredential(t.Context(), a.Tenant, a.Bucket, "exercise-reader", metadata.Read, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	peerReader, err := b.store.IssueCredential(t.Context(), b.Tenant, b.Bucket, "exercise-reader", metadata.Read, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	runDRBrowser(t, "exercise-versions", serverA, reviewer.Token, point, "OBJECT_STORAGE_BROWSER_PEER_ORIGIN="+serverB.URL,
		"OBJECT_STORAGE_BROWSER_PEER_TOKEN="+peerReader.Token, fmt.Sprintf("OBJECT_STORAGE_BROWSER_LOCAL_VERSION=%d", local.ID),
		fmt.Sprintf("OBJECT_STORAGE_BROWSER_PEER_VERSION=%d", peer.ID), "OBJECT_STORAGE_BROWSER_VERSION_SHA256="+*local.SHA256)
}

func runDRBrowser(t *testing.T, phase string, server *httptest.Server, token string, point uint64, extraEnv ...string) {
	t.Helper()
	script := os.Getenv("OBJECT_STORAGE_DR_BROWSER_SCRIPT")
	if script == "" {
		return
	}
	timeout := 55 * time.Second
	if phase == "objects" && os.Getenv("OBJECT_STORAGE_BROWSER_QA") != "" {
		timeout = 110 * time.Second
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	command := exec.CommandContext(ctx, "node", script, phase)
	command.Env = append(os.Environ(), "OBJECT_STORAGE_DR_BROWSER_ORIGIN="+server.URL, "OBJECT_STORAGE_DR_BROWSER_TOKEN="+token,
		fmt.Sprintf("OBJECT_STORAGE_DR_BROWSER_POINT=%d", point))
	command.Env = append(command.Env, extraEnv...)
	result, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("workbench %s: %v %s", phase, err, result)
	}
	t.Logf("workbench phase %s: %s", phase, bytes.TrimSpace(result))
}
