package gateway

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
	"github.com/go-sql-driver/mysql"
)

type replicaFixture struct {
	metadata.SiteBucket
	store      *metadata.Store
	actor      metadata.Principal
	controller *cluster.Controller
	token      string
	root       string
	clusterKey string
}

func newReplicaFixture(t *testing.T, dsn, site, region, bucket, label string) replicaFixture {
	t.Helper()
	return newReplicaFixtureWithCapacity(t, dsn, site, region, bucket, label, 32<<20)
}

func newReplicaFixtureWithCapacity(t *testing.T, dsn, site, region, bucket, label string, capacity int64) replicaFixture {
	return replicaFixtureWithNode(t, dsn, site, region, bucket, label, capacity, inProcessReplica)
}

func inProcessReplica(t *testing.T, root, token string) string {
	t.Helper()
	local, err := node.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { local.Close() })
	handler, err := node.Handler(local, token, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server.URL
}

func replicaFixtureWithNode(t *testing.T, dsn, site, region, bucket, label string, capacity int64, start func(*testing.T, string, string) string) replicaFixture {
	t.Helper()
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(cfg.DBName, "object_storage_test_") {
		t.Fatal("the integration database name must start with object_storage_test_")
	}
	if _, err := metadata.Migrate(dsn); err != nil {
		t.Fatal(err)
	}
	store, err := metadata.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	ctx := t.Context()
	identity, err := store.InitializeStorageSite(ctx, site, region)
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := store.CreateTenant(ctx, "replica-"+label, capacity)
	if err != nil {
		t.Fatal(err)
	}
	credential, err := store.IssueCredential(ctx, tenant.Name, "", "transfer-admin", metadata.Admin, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	actor, err := store.Authenticate(ctx, credential.Token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateBucket(ctx, actor, bucket, metadata.BucketPolicy{Replicas: 1, WriteQuorum: 1, UploadTTL: 3600}); err != nil {
		t.Fatal(err)
	}
	key := hex.EncodeToString(randBytes())
	controller, err := cluster.New(store, key, t.TempDir(), 8)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	name := label + "-" + region
	private, err := cluster.NodeToken(key, name)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := start(t, root, private)
	if _, err := store.RegisterNode(ctx, name, region, endpoint, capacity); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			t.Error(err)
			return
		}
		defer db.Close()
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := db.ExecContext(cleanup, "UPDATE nodes SET state='retired' WHERE name=? AND endpoint=?", name, endpoint); err != nil {
			t.Error(err)
		}
	})
	return replicaFixture{SiteBucket: metadata.SiteBucket{StorageSite: identity, Tenant: tenant.Name, Bucket: bucket},
		store: store, actor: actor, controller: controller, token: credential.Token, root: root, clusterKey: key}
}

func randBytes() []byte {
	key := make([]byte, 32)
	rand.Read(key)
	return key
}

func TestMySQLReplicationRestartsMissingPartAndOrdersDelete(t *testing.T) {
	primaryDSN := os.Getenv("OBJECT_STORAGE_TEST_MYSQL_DSN")
	peerDSN := os.Getenv("OBJECT_STORAGE_TEST_PEER_DSN")
	if primaryDSN == "" || peerDSN == "" {
		t.Skip("set two isolated MySQL DSNs to test cross-site bytes")
	}
	if primaryDSN == peerDSN || peerDSN == os.Getenv("OBJECT_STORAGE_TEST_UPGRADE_DSN") {
		t.Fatal("expected two independent site databases")
	}
	a := newReplicaFixture(t, primaryDSN, "north-one", "north", "releases-source", "transfer")
	b := newReplicaFixture(t, peerDSN, "south-one", "south", "releases-mirror", "transfer")
	ctx := t.Context()
	writeCtx := metadata.WithWriteEpoch(ctx, 1)
	objectKey := "daily/2026-11-27.bin"
	samples := make([][]byte, 10)
	upload := func(writeCtx context.Context, key string) {
		t.Helper()
		upload, err := a.store.BeginUpload(writeCtx, a.actor, a.Bucket, key, nil)
		if err != nil {
			t.Fatal(err)
		}
		req := metadata.CompletionRequest{}
		for i := range samples {
			samples[i] = bytes.Repeat([]byte{byte(i + 7)}, (i+1)*1024)
			part, err := a.controller.PutPart(writeCtx, a.actor, upload.Key,
				cluster.PartInput{Number: i + 1, Size: int64(len(samples[i]))}, bytes.NewReader(samples[i]))
			if err != nil {
				t.Fatal(err)
			}
			req.Parts = append(req.Parts, metadata.CompletionPart{Number: part.Number, SHA256: part.SHA256})
		}
		if _, err := a.controller.Complete(writeCtx, a.actor, upload.Key, req); err != nil {
			t.Fatal(err)
		}
	}
	upload(ctx, objectKey)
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
	target, err := b.store.ConfirmReplicationPair(ctx, b.actor, b.Bucket, offerA.Ticket, 1)
	if err != nil || target.Snapshot != 1 {
		t.Fatalf("receiver must adopt initial snapshot 1: %+v, %v", target, err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	standby := httptest.NewServer(Handler(b.store, b.controller, logger))
	t.Cleanup(standby.Close)
	prefix := "/v1/replication/" + target.ID + "/versions/"
	var calls []string
	type peerCall struct {
		method, path string
		data         []byte
		request      metadata.ReplicaRequest
	}
	send := func(call peerCall, want int, receipt *metadata.ReplicaReceipt) {
		t.Helper()
		token, err := a.store.SignReplicaRequest(ctx, a.actor, a.Bucket, call.request)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, call.method, standby.URL+call.path, bytes.NewReader(call.data))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Replication-Signature", token)
		if call.request.Operation == "part" {
			req.Header.Set("X-Content-SHA256", call.request.Digest)
		}
		res, err := standby.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != want {
			t.Fatalf("%s %s status=%d want=%d body=%s err=%v", call.method, call.path, res.StatusCode, want, raw, err)
		}
		if receipt != nil {
			if err := json.Unmarshal(raw, receipt); err != nil {
				t.Fatal(err)
			}
		}
		calls = append(calls, fmt.Sprintf("%s %s %d", call.method, call.path, want))
	}
	prepare := func(sequence uint64) (peerCall, metadata.ReplicaExport) {
		t.Helper()
		version, err := a.store.SourceReplicaVersion(ctx, a.actor, a.Bucket, sequence)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(version.Manifest)
		if err != nil {
			t.Fatal(err)
		}
		digest, err := version.Manifest.Digest()
		if err != nil {
			t.Fatal(err)
		}
		return peerCall{method: http.MethodPost, path: fmt.Sprintf("%s%d", prefix, sequence), data: raw,
			request: metadata.ReplicaRequest{Operation: "prepare", Sequence: sequence, Digest: digest}}, version
	}
	start, object := prepare(1)
	var receipt metadata.ReplicaReceipt
	send(start, http.StatusOK, &receipt)
	if len(receipt.Missing) != 10 {
		t.Fatalf("initial missing parts: %+v", receipt)
	}
	for i, part := range object.Manifest.Parts {
		number := i + 1
		call := peerCall{method: http.MethodPut, path: fmt.Sprintf("%s1/parts/%d", prefix, number), data: samples[i],
			request: metadata.ReplicaRequest{Operation: "part", Sequence: 1, Part: number, Digest: part.SHA256}}
		if number != 8 {
			send(call, http.StatusNoContent, nil)
			continue
		}
		token, err := a.store.SignReplicaRequest(ctx, a.actor, a.Bucket, call.request)
		if err != nil {
			t.Fatal(err)
		}
		connection, err := net.DialTimeout("tcp", standby.Listener.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_, err = fmt.Fprintf(connection, "PUT %s HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\nX-Replication-Signature: %s\r\nX-Content-SHA256: %s\r\n\r\n",
			call.path, standby.Listener.Addr(), len(call.data), token, part.SHA256)
		if err == nil {
			_, err = connection.Write(call.data[:1024])
		}
		connection.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.store.DeleteObject(writeCtx, a.actor, a.Bucket, objectKey, nil); err != nil {
		t.Fatal(err)
	}
	tombstone, _ := prepare(2)
	send(tombstone, http.StatusOK, nil)
	send(peerCall{method: http.MethodPost, path: prefix + "2/commit", request: metadata.ReplicaRequest{Operation: "commit", Sequence: 2}},
		http.StatusAccepted, &receipt)
	if receipt.Checkpoint != 0 || receipt.LocalVersion != 0 {
		t.Fatalf("future delete exposed before preceding object: %+v", receipt)
	}
	standby.Close()
	var callsMu sync.Mutex
	var parts []string
	handler := Handler(b.store, b.controller, logger)
	standby = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			callsMu.Lock()
			parts = append(parts, r.URL.Path)
			callsMu.Unlock()
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(standby.Close)
	send(start, http.StatusOK, &receipt)
	if !slices.Equal(receipt.Missing, []int{8}) {
		t.Fatalf("resumed missing list: %+v", receipt)
	}
	sender, err := cluster.NewReplicationSender(a.controller, standby.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	var rule metadata.ReplicationRule
	if os.Getenv("OBJECT_STORAGE_DR_BROWSER_SCRIPT") != "" {
		primary := httptest.NewServer(HandlerWithReplication(a.store, a.controller, logger, sender))
		defer primary.Close()
		runDRBrowser(t, "queue", primary, a.token, 0, "OBJECT_STORAGE_BROWSER_BUCKET="+a.Bucket,
			"OBJECT_STORAGE_BROWSER_PEER_ORIGIN="+standby.URL, "OBJECT_STORAGE_BROWSER_PEER_TOKEN="+b.token,
			"OBJECT_STORAGE_BROWSER_PEER_BUCKET="+b.Bucket, "OBJECT_STORAGE_BROWSER_QUEUE_KEY="+objectKey,
			"OBJECT_STORAGE_BROWSER_QUEUE_SHA256="+*object.Manifest.SHA256,
			"OBJECT_STORAGE_BROWSER_MISSING_SHA256="+object.Manifest.Parts[7].SHA256)
		rule, err = a.store.ReplicationRule(ctx, a.actor, a.Bucket)
	} else {
		rule, err = sender.Retry(ctx, a.actor, a.Bucket, 1)
	}
	callsMu.Lock()
	retried := slices.Clone(parts)
	callsMu.Unlock()
	if err != nil || rule.Acknowledged != 2 || !slices.Equal(retried, []string{prefix + "1/parts/8"}) {
		t.Fatalf("resume ack and observed PUTs: %+v, %v, %v", rule, retried, err)
	}
	history, err := b.store.ListObjects(ctx, b.actor, b.Bucket, "daily/", "", true, 10)
	if err != nil || len(history.Items) != 2 || history.Items[0].Kind != "delete_marker" || history.Items[1].Kind != "object" {
		t.Fatalf("expected ordered mirrored history: %+v, %v", history, err)
	}
	path := fmt.Sprintf("/v1/buckets/%s/object?key=%s&version_id=%d", b.Bucket, objectKey, history.Items[1].ID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, standby.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+b.token)
	res, err := standby.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	content, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusOK || !bytes.Equal(content, bytes.Join(samples, nil)) {
		t.Fatalf("restored mirror: HTTP %d, %d bytes, %v", res.StatusCode, len(content), err)
	}
	t.Logf("snapshot=1 tombstone=2 early_checkpoint=0 final_checkpoint=%d retried_parts=%v mirrored_bytes=%d sha256=%x peer_calls=%d",
		rule.Acknowledged, retried, len(content), sha256.Sum256(content), len(calls))
	upload(writeCtx, "daily/replacement.bin")
	rule, err = sender.Copy(ctx, a.actor, a.Bucket, 1)
	if err != nil || rule.Acknowledged != 3 {
		t.Fatalf("incremental upload after original snapshot: %+v, %v", rule, err)
	}
	catalogFixture(t, a, b, standby.URL, logger, bytes.Join(samples, nil), objectKey)
}

func catalogFixture(t *testing.T, source, standby replicaFixture, standbyURL string, logger *slog.Logger, objectBytes []byte, originalKey string) {
	t.Helper()
	ctx := t.Context()
	origin := httptest.NewServer(Handler(source.store, source.controller, logger))
	defer origin.Close()
	type siteHTTP struct {
		url   string
		token string
		path  string
	}
	a := siteHTTP{origin.URL, source.token, "/v1/buckets/" + source.Bucket + "/recovery-points"}
	b := siteHTTP{standbyURL, standby.token, "/v1/buckets/" + standby.Bucket + "/recovery-points"}
	client := &http.Client{Timeout: 10 * time.Second}
	call := func(site siteHTTP, method, path string, input any, want int, decoded any) []byte {
		t.Helper()
		jsonBody, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, method, site.url+site.path+path, bytes.NewReader(jsonBody))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+site.token)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != want {
			t.Fatalf("%s %s %s = %d expected %d: %s (%v)", method, site.path, path, res.StatusCode, want, raw, err)
		}
		if decoded != nil {
			if err := json.Unmarshal(raw, decoded); err != nil {
				t.Fatal(err)
			}
		}
		return raw
	}
	build := func(site siteHTTP) metadata.RecoveryPoint {
		t.Helper()
		var point metadata.RecoveryPoint
		call(site, http.MethodPost, "", map[string]any{"checkpoint_seq": 3}, http.StatusAccepted, &point)
		path := fmt.Sprintf("/%d/verify", point.ID)
		call(site, http.MethodPost, path, map[string]any{"verified_seq": 0, "limit": 2}, http.StatusAccepted, &point)
		if point.Cursor != 2 || point.Versions != 3 {
			t.Fatalf("catalog did not persist its batch cursor: %+v", point)
		}
		call(site, http.MethodPost, path, map[string]any{"verified_seq": 2, "limit": 2}, http.StatusOK, &point)
		return point
	}
	first, mirror := build(a), build(b)
	if first.Manifest != mirror.Manifest || mirror.State != "verified" || mirror.Markers != 1 || mirror.Objects != 2 {
		t.Fatalf("catalogs disagree: %+v / %+v", first, mirror)
	}
	var signed map[string]string
	call(a, http.MethodGet, fmt.Sprintf("/%d/attestation", first.ID), nil, http.StatusOK, &signed)
	var compare metadata.RecoveryComparison
	call(b, http.MethodPost, fmt.Sprintf("/%d/compare", mirror.ID), map[string]string{"peer_attestation": signed["attestation"]}, http.StatusOK, &compare)
	if !compare.Mirrors || !compare.Healthy {
		t.Fatalf("signed recovery comparison: %+v", compare)
	}
	zipped := call(b, http.MethodGet, fmt.Sprintf("/%d/restore.zip?prefix=daily%%2F", mirror.ID), nil, http.StatusOK, nil)
	restore, err := zip.NewReader(bytes.NewReader(zipped), int64(len(zipped)))
	if err != nil || len(restore.File) != 3 {
		t.Fatalf("isolated recovery archive: %+v, %v", restore, err)
	}
	for _, member := range restore.File[1:] {
		file, err := member.Open()
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(file)
		file.Close()
		if err != nil || !bytes.Equal(raw, objectBytes) {
			t.Fatalf("isolated recovery member %s: %d bytes %v", member.Name, len(raw), err)
		}
	}
	page, err := standby.store.RecoveryEntries(ctx, standby.actor, standby.Bucket, mirror.ID, 0, "", 10)
	if err != nil || len(page.Entries) != 3 || page.Entries[2].Sequence != 3 || page.Entries[0].Key != originalKey {
		t.Fatalf("three-version recovery manifest: %+v, %v", page, err)
	}
	object, err := standby.store.RecoveryObject(ctx, standby.actor, standby.Bucket, mirror.ID, 1)
	if err != nil {
		t.Fatal(err)
	}
	block := object.Blocks[0].Block
	digest := hex.EncodeToString(block.Blob.Digest[:])
	path := filepath.Join(standby.root, "blocks", fmt.Sprint(block.Blob.Tenant), digest[:2], fmt.Sprintf("%s-%d", digest, block.Blob.Generation))
	if err := os.WriteFile(path, bytes.Repeat([]byte{0x4e}, int(block.Size)), 0o600); err != nil {
		t.Fatal(err)
	}
	damaged := build(b)
	if damaged.Damaged != 2 || damaged.Objects != 0 || damaged.State != "incomplete" || damaged.Manifest != mirror.Manifest {
		t.Fatalf("one shared damaged block must affect both object versions: %+v", damaged)
	}
	t.Logf("recovery primary_id=%d standby_id=%d versions=%d verified_objects=%d markers=%d checkpoint=%d manifest=%s bytes_zip=%d damage_id=%d physical_bad_blocks=1 affected_versions=%d",
		first.ID, mirror.ID, mirror.Versions, mirror.Objects, mirror.Markers, mirror.Checkpoint, mirror.Manifest, len(zipped), damaged.ID, damaged.Damaged)
}
