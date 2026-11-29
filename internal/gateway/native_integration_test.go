package gateway

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
	"github.com/go-sql-driver/mysql"
)

func TestMySQLGatewayResumesPartsAndRequiresTwoNodes(t *testing.T) {
	dsn := os.Getenv("OBJECT_STORAGE_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set OBJECT_STORAGE_TEST_MYSQL_DSN for MySQL integration tests")
	}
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
	logger := slog.New(slog.DiscardHandler)
	var secret [32]byte
	rand.Read(secret[:])
	key := hex.EncodeToString(secret[:])
	controller, err := cluster.New(store, key, t.TempDir(), 32)
	if err != nil {
		t.Fatal(err)
	}
	var nonce [6]byte
	rand.Read(nonce[:])
	suffix := hex.EncodeToString(nonce[:])
	var dataStores []*node.Store
	var dataRoots []string
	var offline [3]atomic.Bool
	var nodeNames []string
	for i := range 3 {
		name := fmt.Sprintf("node-%d-%s", i, suffix)
		private, err := cluster.NodeToken(key, name)
		if err != nil {
			t.Fatal(err)
		}
		root := t.TempDir()
		local, err := node.Open(root)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { local.Close() })
		handler, err := node.Handler(local, private, logger)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			if offline[i].Load() {
				panic(http.ErrAbortHandler)
			}
			handler.ServeHTTP(response, request)
		}))
		t.Cleanup(server.Close)
		if _, err := store.RegisterNode(ctx, name, fmt.Sprintf("zone-%d", i), server.URL, 32<<20); err != nil {
			t.Fatal(err)
		}
		dataStores = append(dataStores, local)
		dataRoots = append(dataRoots, root)
		nodeNames = append(nodeNames, name)
	}
	tenant, err := store.CreateTenant(ctx, "gateway-"+suffix, 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	credential, err := store.IssueCredential(ctx, tenant.Name, "", "sample-admin", metadata.Admin, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	handler := Handler(store, controller, logger)
	var loseReceipt atomic.Bool
	var loseBatchReceipt atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		lostUpload := strings.HasSuffix(request.URL.Path, "/complete") && loseReceipt.Swap(false)
		lostBatch := strings.HasSuffix(request.URL.Path, "/execute") && loseBatchReceipt.Swap(false)
		if request.Method == http.MethodPost && (lostUpload || lostBatch) {
			recorded := httptest.NewRecorder()
			handler.ServeHTTP(recorded, request)
			if recorded.Code == http.StatusOK {
				panic(http.ErrAbortHandler)
			}
			t.Errorf("lost-receipt fixture had status %d: %s", recorded.Code, recorded.Body)
			response.WriteHeader(recorded.Code)
			response.Write(recorded.Body.Bytes())
			return
		}
		handler.ServeHTTP(response, request)
	}))
	t.Cleanup(server.Close)
	httpClient := &http.Client{Timeout: 20 * time.Second}
	exchangeAs := func(token string, method, path string, content []byte, replace string, want int, output any) error {
		req, err := http.NewRequestWithContext(ctx, method, server.URL+path, bytes.NewReader(content))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if replace != "" {
			req.Header.Set("X-Replace-Part-Revision", replace)
		}
		response, err := httpClient.Do(req)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			return err
		}
		if response.StatusCode != want {
			return fmt.Errorf("%s %s status = %d, want %d: %s", method, path, response.StatusCode, want, body)
		}
		if output != nil {
			return json.Unmarshal(body, output)
		}
		return nil
	}
	exchange := func(method, path string, content []byte, replace string, want int, output any) error {
		return exchangeAs(credential.Token, method, path, content, replace, want, output)
	}
	request := func(method, path string, content []byte, replace string, want int, output any) {
		t.Helper()
		if err := exchange(method, path, content, replace, want, output); err != nil {
			t.Fatal(err)
		}
	}
	request(http.MethodPost, "/v1/buckets", []byte(`{"name":"archive-files","policy":{"replica_count":2,"write_quorum":2,"upload_ttl_seconds":3600,"version_retention_seconds":3600}}`), "", http.StatusCreated, nil)
	var upload metadata.Upload
	request(http.MethodPost, "/v1/buckets/archive-files/uploads", []byte(`{"object_key":"samples/文档.bin","planned_bytes":12582912}`), "", http.StatusCreated, &upload)
	objectPath := "/v1/buckets/archive-files/object?key=" + url.QueryEscape(upload.ObjectKey)
	request(http.MethodGet, objectPath, nil, "", http.StatusNotFound, nil)
	partPath := func(number int) string { return fmt.Sprintf("/v1/uploads/%s/parts/%d", upload.Key, number) }
	samples := [][]byte{bytes.Repeat([]byte{1}, 4<<20), bytes.Repeat([]byte{2}, 4<<20), bytes.Repeat([]byte{3}, 4<<20)}
	var first metadata.Part
	request(http.MethodPut, partPath(1), samples[0], "", http.StatusOK, &first)
	request(http.MethodPut, partPath(3), samples[2], "", http.StatusOK, nil)
	connection, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = fmt.Fprintf(connection, "PUT %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\n\r\n",
		partPath(2), server.Listener.Addr().String(), credential.Token, len(samples[1]))
	if err == nil {
		_, err = connection.Write(samples[1][:16<<10])
	}
	connection.Close()
	if err != nil {
		t.Fatal("failed to start interrupted test transfer")
	}
	var parts []metadata.Part
	request(http.MethodGet, "/v1/uploads/"+upload.Key+"/parts", nil, "", http.StatusOK, &parts)
	if len(parts) != 2 || parts[0].Number != 1 || parts[1].Number != 3 {
		t.Fatalf("parts after interruption = %+v", parts)
	}
	digest := func(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }
	absent := uint64(0)
	manifest := metadata.CompletionRequest{ExpectedVersion: &absent, Parts: []metadata.CompletionPart{
		{Number: 1, SHA256: digest(samples[0])},
		{Number: 2, SHA256: digest(samples[1])},
		{Number: 3, SHA256: digest(samples[2])},
	}}
	encode := func(value any) []byte {
		t.Helper()
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	completePath := "/v1/uploads/" + upload.Key + "/complete"
	var missing problem
	request(http.MethodPost, completePath, encode(manifest), "", http.StatusConflict, &missing)
	if missing.Code != "MISSING_PARTS" || len(missing.MissingParts) != 1 || missing.MissingParts[0] != 2 {
		t.Fatalf("missing part response = %+v", missing)
	}
	request(http.MethodPut, partPath(2), samples[1], "", http.StatusOK, nil)
	var replay metadata.Part
	request(http.MethodPut, partPath(1), samples[0], "", http.StatusOK, &replay)
	if replay != first {
		t.Fatalf("part replay = %+v, original = %+v", replay, first)
	}
	request(http.MethodPut, partPath(1), samples[1], "", http.StatusConflict, nil)
	request(http.MethodPut, partPath(1), samples[1], "1", http.StatusOK, &replay)
	if replay.Revision != 2 || replay.SHA256 == first.SHA256 {
		t.Fatalf("part replacement = %+v", replay)
	}
	request(http.MethodPut, partPath(1), samples[0], "2", http.StatusOK, &replay)
	if replay.Revision != 3 || replay.SHA256 != first.SHA256 {
		t.Fatalf("part restoration = %+v", replay)
	}
	for i, sample := range samples {
		address := node.Blob{Tenant: tenant.ID, Digest: sha256.Sum256(sample), Generation: 1}
		copies := 0
		for _, local := range dataStores {
			if size, err := local.Verify(ctx, address); err == nil && size == int64(len(sample)) {
				copies++
			}
		}
		if copies != 2 {
			t.Fatalf("sample %d has %d verified copies", i+1, copies)
		}
	}
	canonical := encode(manifest)
	var receipts [2]metadata.Version
	var workers sync.WaitGroup
	for i := range receipts {
		workers.Go(func() {
			if err := exchange(http.MethodPost, completePath, canonical, "", http.StatusOK, &receipts[i]); err != nil {
				t.Error(err)
			}
		})
	}
	workers.Wait()
	hash := sha256.New()
	for _, sample := range samples {
		hash.Write(sample)
	}
	if receipts[0].ID == 0 || receipts[0].ID != receipts[1].ID || receipts[0].Revision != 1 ||
		receipts[0].Bytes != 12<<20 || receipts[0].SHA256 == nil || *receipts[0].SHA256 != hex.EncodeToString(hash.Sum(nil)) {
		t.Fatalf("concurrent completion receipts = %+v", receipts)
	}
	manifest.ExpectedVersion = nil
	request(http.MethodPost, completePath, encode(manifest), "", http.StatusConflict, nil)
	var usage metadata.Usage
	request(http.MethodGet, "/v1/usage", nil, "", http.StatusOK, &usage)
	if usage.Live != 12<<20 || usage.DistinctBlocks != 12<<20 || usage.PhysicalHealthy != 24<<20 || usage.RetainedHistory != 0 || usage.Reserved != 0 {
		t.Fatalf("usage for one 12 MiB object = %+v", usage)
	}
	reportPath := "/v1/buckets/archive-files/object-report.json?key=" + url.QueryEscape(upload.ObjectKey) + fmt.Sprintf("&version_id=%d", receipts[0].ID)
	var report metadata.ObjectReport
	request(http.MethodGet, reportPath, nil, "", http.StatusOK, &report)
	if report.Format != "object-storage/object-report-v1" || report.CredentialID != credential.ID || report.GeneratedAt.IsZero() ||
		report.Version.ID != receipts[0].ID || report.DistinctBytes != 12<<20 || report.PhysicalReservedBytes != 24<<20 ||
		report.PhysicalHealthyBytes != 24<<20 || report.PhysicalPendingBytes != 0 || len(report.Parts) != 3 {
		t.Fatalf("incorrect version report: %+v", report)
	}
	for _, part := range report.Parts {
		if len(part.Replicas) != 2 || part.Replicas[0].Node == part.Replicas[1].Node || part.Target != 2 || part.Healthy != 2 {
			t.Fatalf("reported replicas differ from node verification: %+v", part)
		}
	}
	reader, err := store.IssueCredential(ctx, tenant.Name, "archive-files", "sample-reader", metadata.Read, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := exchangeAs(reader.Token, http.MethodGet, reportPath, nil, "", http.StatusForbidden, nil); err != nil {
		t.Fatal(err)
	}
	request(http.MethodPut, "/v1/usage/quota", []byte(`{"quota_bytes":1}`), "", http.StatusInsufficientStorage, nil)
	request(http.MethodPut, "/v1/usage/quota", []byte(`{"quota_bytes":67108864}`), "", http.StatusOK, nil)

	var interrupted metadata.Upload
	request(http.MethodPost, "/v1/buckets/archive-files/uploads", []byte(`{"object_key":"receipt/lost.bin","planned_bytes":0}`), "", http.StatusCreated, &interrupted)
	interruptedPath := "/v1/uploads/" + interrupted.Key
	request(http.MethodPut, interruptedPath+"/parts/1", nil, "", http.StatusOK, nil)
	emptyManifest := encode(metadata.CompletionRequest{Parts: []metadata.CompletionPart{{Number: 1, SHA256: digest(nil)}}})
	loseReceipt.Store(true)
	if err := exchange(http.MethodPost, interruptedPath+"/complete", emptyManifest, "", http.StatusOK, nil); err == nil {
		t.Fatal("completed request unexpectedly returned a receipt")
	}
	request(http.MethodGet, interruptedPath, nil, "", http.StatusOK, &interrupted)
	if interrupted.State != "published" || interrupted.VersionID == nil {
		t.Fatalf("missing-receipt session did not persist a version: %+v", interrupted)
	}
	var retried metadata.Version
	request(http.MethodPost, interruptedPath+"/complete", emptyManifest, "", http.StatusOK, &retried)
	if retried.ID != *interrupted.VersionID || retried.Revision != 1 {
		t.Fatalf("retry after lost response created a different version: %+v", retried)
	}
	var recent metadata.UploadPage
	request(http.MethodGet, "/v1/buckets/archive-files/uploads?state=published&limit=1", nil, "", http.StatusOK, &recent)
	if len(recent.Items) != 1 || recent.Items[0].Key != interrupted.Key || recent.NextBefore == 0 {
		t.Fatalf("published uploads page = %+v", recent)
	}

	get := func(method, path, rangeText, noneMatch string, want int) ([]byte, http.Header) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+credential.Token)
		req.Header.Set("Range", rangeText)
		req.Header.Set("If-None-Match", noneMatch)
		response, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		if response.StatusCode != want {
			t.Fatalf("%s %s status = %d, want %d: %q", method, path, response.StatusCode, want, body[:min(256, len(body))])
		}
		return body, response.Header
	}
	body, headers := get(http.MethodGet, objectPath, "bytes=100-199", "", http.StatusPartialContent)
	if len(body) != 100 || !bytes.Equal(body, samples[0][100:200]) || headers.Get("Content-Range") != "bytes 100-199/12582912" {
		t.Fatalf("bounded read has length %d and range %q", len(body), headers.Get("Content-Range"))
	}
	_, headers = get(http.MethodGet, objectPath, "bytes=12582912-", "", http.StatusRequestedRangeNotSatisfiable)
	if headers.Get("Content-Range") != "bytes */12582912" {
		t.Fatalf("invalid range response = %v", headers)
	}
	_, headers = get(http.MethodHead, objectPath, "", "", http.StatusOK)
	if headers.Get("Content-Length") != "12582912" || headers.Get("ETag") != `"`+*receipts[0].SHA256+`"` {
		t.Fatalf("HEAD response = %v", headers)
	}
	get(http.MethodGet, objectPath, "", "W/"+headers.Get("ETag"), http.StatusNotModified)
	if empty, _ := get(http.MethodGet, "/v1/buckets/archive-files/object?key=receipt%2Flost.bin", "", "", http.StatusOK); len(empty) != 0 {
		t.Fatalf("empty object has %d bytes", len(empty))
	}

	secondManifest := metadata.CompletionRequest{ExpectedVersion: &absent, Parts: []metadata.CompletionPart{{Number: 1, SHA256: digest(samples[1])}}}
	for _, key := range []string{upload.ObjectKey, "samples/zz.bin"} {
		var other metadata.Upload
		request(http.MethodPost, "/v1/buckets/archive-files/uploads", encode(map[string]any{"object_key": key, "planned_bytes": 4 << 20}), "", http.StatusCreated, &other)
		request(http.MethodPut, "/v1/uploads/"+other.Key+"/parts/1", samples[1], "", http.StatusOK, nil)
		want := http.StatusOK
		if key == upload.ObjectKey {
			want = http.StatusPreconditionFailed
		}
		request(http.MethodPost, "/v1/uploads/"+other.Key+"/complete", encode(secondManifest), "", want, nil)
		if want != http.StatusOK {
			request(http.MethodDelete, "/v1/uploads/"+other.Key, nil, "", http.StatusOK, nil)
		}
	}
	listPath := "/v1/buckets/archive-files/objects?prefix=samples%2F&limit=1"
	var page metadata.ObjectPage
	request(http.MethodGet, listPath, nil, "", http.StatusOK, &page)
	if len(page.Items) != 1 || page.Items[0].ObjectKey != "samples/zz.bin" || page.NextCursor == "" {
		t.Fatalf("first object page = %+v", page)
	}
	cursor := page.NextCursor
	var marker metadata.Version
	request(http.MethodDelete, objectPath+fmt.Sprintf("&expected_version=%d", receipts[0].ID), nil, "", http.StatusOK, &marker)
	if marker.Revision != 2 || marker.ID == receipts[0].ID || marker.Kind != "delete_marker" {
		t.Fatalf("delete marker = %+v", marker)
	}
	request(http.MethodGet, objectPath, nil, "", http.StatusNotFound, nil)
	page = metadata.ObjectPage{}
	request(http.MethodGet, listPath+"&cursor="+url.QueryEscape(cursor), nil, "", http.StatusOK, &page)
	if len(page.Items) != 1 || page.Items[0].ID != receipts[0].ID || page.NextCursor != "" {
		t.Fatalf("snapshot page after deletion = %+v", page)
	}
	page = metadata.ObjectPage{}
	historyPath := "/v1/buckets/archive-files/objects?prefix=" + url.QueryEscape(upload.ObjectKey) + "&versions=true&limit=1"
	request(http.MethodGet, historyPath, nil, "", http.StatusOK, &page)
	if len(page.Items) != 1 || page.Items[0].ID != marker.ID || page.NextCursor == "" {
		t.Fatalf("first history page = %+v", page)
	}
	cursor = page.NextCursor
	page = metadata.ObjectPage{}
	request(http.MethodGet, historyPath+"&cursor="+url.QueryEscape(cursor), nil, "", http.StatusOK, &page)
	if len(page.Items) != 1 || page.Items[0].ID != receipts[0].ID || page.NextCursor != "" {
		t.Fatalf("second history page = %+v", page)
	}
	historical := objectPath + fmt.Sprintf("&version_id=%d", receipts[0].ID)
	offline[1].Store(true)
	body, _ = get(http.MethodGet, historical, "", "", http.StatusOK)
	if digest(body) != *receipts[0].SHA256 {
		t.Fatalf("historical read after one node went offline hashes to %s", digest(body))
	}
	offline[2].Store(true)
	request(http.MethodPost, "/v1/buckets/archive-files/uploads", []byte(`{"object_key":"single-node.bin","planned_bytes":4}`), "", http.StatusCreated, &upload)
	var failure problem
	request(http.MethodPut, partPath(1), []byte{4, 5, 6, 7}, "", http.StatusServiceUnavailable, &failure)
	if failure.Code != "REPLICA_QUORUM_UNAVAILABLE" {
		t.Fatalf("one-node placement error = %+v", failure)
	}
	request(http.MethodGet, "/v1/uploads/"+upload.Key+"/parts", nil, "", http.StatusOK, &parts)
	if len(parts) != 0 {
		t.Fatalf("undurable part appeared in resumable manifest: %+v", parts)
	}
	t.Log("missing part resumed; concurrent completion published one version; byte ranges checked; historical read survived a node outage; single-node write rejected")

	offline[1].Store(false)
	offline[2].Store(false)
	principal, err := store.Authenticate(ctx, credential.Token)
	if err != nil {
		t.Fatal(err)
	}
	const integrityFixtureKey = "samples/文档.bin"
	object, err := store.Object(ctx, principal, "archive-files", integrityFixtureKey, receipts[0].ID, true)
	if err != nil || len(object.Blocks) != 3 {
		t.Fatalf("load object manifest for maintenance = %+v, %v", object, err)
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	fixtureSQL := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	copies := func(blob node.Blob) []int {
		t.Helper()
		var indices []int
		for i, local := range dataStores {
			if _, err := local.Verify(ctx, blob); err == nil {
				indices = append(indices, i)
			}
		}
		return indices
	}
	damage := func(blob node.Blob, index int) string {
		t.Helper()
		code := fmt.Sprintf("%x", blob.Digest)
		path := filepath.Join(dataRoots[index], "blocks", fmt.Sprint(blob.Tenant), code[:2], fmt.Sprintf("%s-%d", code, blob.Generation))
		content := bytes.Repeat([]byte{0x7b + byte(index)}, 4<<20)
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		return digest(content)
	}
	checkOne := func(block metadata.ManifestBlock) metadata.CheckResult {
		t.Helper()
		fixtureSQL("UPDATE blocks SET next_check_at = UTC_TIMESTAMP(6) - INTERVAL 2 DAY WHERE id = ?", block.ID)
		for range 64 {
			check, ok, err := controller.CheckNext(ctx)
			if err != nil || !ok {
				t.Fatalf("check block %d = %+v, %t, %v", block.ID, check, ok, err)
			}
			if check.BlockID == block.ID {
				return check
			}
		}
		t.Fatalf("block %d was never inspected", block.ID)
		return metadata.CheckResult{}
	}
	firstBlock := object.Blocks[0]
	indices := copies(firstBlock.Blob)
	if len(indices) != 2 {
		t.Fatalf("repair fixture has %d sources", len(indices))
	}
	observedBeforeRepair := damage(firstBlock.Blob, indices[0])
	repaired := checkOne(firstBlock)
	if repaired.State != "healthy" || repaired.Healthy != 2 || len(copies(firstBlock.Blob)) != 2 {
		t.Fatalf("damaged copy repair = %+v", repaired)
	}
	request(http.MethodGet, reportPath, nil, "", http.StatusOK, &report)
	if part := report.Parts[0]; part.State == nil || *part.State != "healthy" || part.CheckedAt == nil || part.Attempt != repaired.Attempt || part.Healthy != 2 {
		t.Fatalf("report did not retain measured repair: %+v", part)
	}
	verifyMismatch := func(part metadata.PartHealth, block metadata.ManifestBlock, latest metadata.CheckResult, observedAt uint64, observed []string) {
		t.Helper()
		if part.State == nil || *part.State != latest.State || part.Attempt == nil || *part.Attempt != latest.Attempt || part.CheckedAt == nil {
			t.Fatalf("incorrect latest check: %+v", part)
		}
		mismatch := part.Mismatch
		if mismatch == nil || mismatch.Attempt != observedAt || mismatch.CheckedAt.IsZero() || mismatch.CheckedAt.After(*part.CheckedAt) ||
			mismatch.Expected != hex.EncodeToString(block.Blob.Digest[:]) || !slices.Equal(mismatch.Observed, observed) {
			t.Fatalf("incorrect digest evidence: %+v, expected observed digests %v", mismatch, observed)
		}
	}
	verifyPath := "/v1/buckets/archive-files/integrity?key=" + url.QueryEscape(integrityFixtureKey) + fmt.Sprintf("&version_id=%d", receipts[0].ID)
	var integrity metadata.Integrity
	request(http.MethodGet, verifyPath, nil, "", http.StatusOK, &integrity)
	verifyMismatch(integrity.Parts[0], firstBlock, repaired, repaired.Attempt, []string{observedBeforeRepair})
	confirmed := checkOne(firstBlock)
	if confirmed.State != "healthy" || confirmed.Attempt <= repaired.Attempt {
		t.Fatalf("repair could not be verified again: %+v", confirmed)
	}
	integrity = metadata.Integrity{}
	request(http.MethodGet, verifyPath, nil, "", http.StatusOK, &integrity)
	verifyMismatch(integrity.Parts[0], firstBlock, confirmed, repaired.Attempt, []string{observedBeforeRepair})
	runDRBrowser(t, "integrity", server, credential.Token, receipts[0].ID,
		"OBJECT_STORAGE_BROWSER_BUCKET=archive-files", "OBJECT_STORAGE_BROWSER_INTEGRITY_KEY="+integrityFixtureKey,
		"OBJECT_STORAGE_BROWSER_INTEGRITY_PART=1", "OBJECT_STORAGE_BROWSER_INTEGRITY_STATE=通过",
		fmt.Sprintf("OBJECT_STORAGE_BROWSER_INTEGRITY_ATTEMPT=%d", confirmed.Attempt),
		fmt.Sprintf("OBJECT_STORAGE_BROWSER_MISMATCH_ATTEMPT=%d", repaired.Attempt),
		"OBJECT_STORAGE_BROWSER_INTEGRITY_EXPECTED="+hex.EncodeToString(firstBlock.Blob.Digest[:]),
		"OBJECT_STORAGE_BROWSER_INTEGRITY_OBSERVED="+observedBeforeRepair)
	t.Logf("block %d repaired from the second verified replica", firstBlock.ID)
	fixtureSQL("UPDATE object_versions SET prune_after = UTC_TIMESTAMP(6) - INTERVAL 1 SECOND WHERE id = ?", receipts[0].ID)
	protectionPath := fmt.Sprintf("/v1/buckets/archive-files/versions/%d/archive", receipts[0].ID)
	deadline := time.Now().UTC().Add(time.Hour)
	var protection metadata.ArchiveProtection
	request(http.MethodPut, protectionPath, encode(metadata.ArchiveUpdate{RetainUntil: &deadline}), "", http.StatusOK, &protection)
	if ok, err := store.PruneVersion(ctx); ok || err != nil {
		t.Fatalf("unexpired archive was pruned = %t, %v", ok, err)
	}
	snapshot, _ := get(http.MethodGet, historical, "", "", http.StatusOK)
	if digest(snapshot) != *receipts[0].SHA256 {
		t.Fatal("protected version bytes changed")
	}
	if err := exchangeAs(reader.Token, http.MethodPut, protectionPath, encode(metadata.ArchiveUpdate{
		ExpectedRevision: protection.Revision, FreezeReason: "unauthorized"}), "", http.StatusForbidden, nil); err != nil {
		t.Fatal(err)
	}
	request(http.MethodPut, protectionPath, encode(metadata.ArchiveUpdate{
		ExpectedRevision: protection.Revision, FreezeReason: "hold fixture for audit"}), "", http.StatusOK, &protection)
	if protection.FrozenAt == nil {
		t.Fatal("freeze was not stored")
	}
	fixtureSQL("UPDATE archive_protections SET retain_until = UTC_TIMESTAMP(6) - INTERVAL 1 SECOND WHERE id = ?", protection.ID)
	var release metadata.ArchiveRelease
	workers.Go(func() {
		var err error
		release, err = store.RequestArchiveRelease(ctx, principal, "archive-files", receipts[0].ID, protection.Revision, "withdraw-request", "case closed")
		if err != nil {
			t.Error(err)
		}
	})
	workers.Go(func() {
		if ok, err := store.PruneVersion(ctx); ok || err != nil {
			t.Errorf("effective freeze did not block concurrent collection = %t, %v", ok, err)
		}
	})
	workers.Wait()
	if release.ID == 0 {
		t.Fatal("release approval request was not saved")
	}
	if _, err := store.ApproveArchiveRelease(ctx, principal, "archive-files", receipts[0].ID, release.ID, "same-actor"); !errors.Is(err, metadata.ErrForbidden) {
		t.Fatalf("requester approved own release: %v", err)
	}
	reviewer, err := store.IssueCredential(ctx, tenant.Name, "archive-files", "archive-reviewer", metadata.Admin, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	reviewerPrincipal, err := store.Authenticate(ctx, reviewer.Token)
	if err != nil {
		t.Fatal(err)
	}
	approved, err := store.ApproveArchiveRelease(ctx, reviewerPrincipal, "archive-files", receipts[0].ID, release.ID, "reviewer-confirmed")
	if err != nil || approved.ApprovedBy == nil || *approved.ApprovedBy != reviewer.ID {
		t.Fatalf("missing approved release: %+v, %v", approved, err)
	}
	var releases []metadata.ArchiveRelease
	if err := exchangeAs(reader.Token, http.MethodGet, protectionPath+"/releases", nil, "", http.StatusOK, &releases); err != nil ||
		len(releases) != 1 || releases[0].ID != release.ID || releases[0].ApprovedAt == nil {
		t.Fatalf("release receipt readback: %+v, %v", releases, err)
	}
	if ok, err := store.PruneVersion(ctx); !ok || err != nil {
		t.Fatalf("prune old version = %t, %v", ok, err)
	}
	replayedRelease, err := store.ApproveArchiveRelease(ctx, reviewerPrincipal, "archive-files", receipts[0].ID, release.ID, "reviewer-confirmed")
	if err != nil || replayedRelease.ID != release.ID {
		t.Fatalf("approval did not replay after collection: %+v, %v", replayedRelease, err)
	}
	t.Logf("archive version=%d lock=%d release=%d sha256=%s requester=%d approver=%d", receipts[0].ID, protection.ID, release.ID,
		*receipts[0].SHA256, release.RequestedBy, reviewer.ID)
	get(http.MethodGet, historical, "", "", http.StatusGone)
	for _, block := range object.Blocks {
		fixtureSQL("UPDATE blocks SET last_reference_at = UTC_TIMESTAMP(6) - INTERVAL 2 HOUR WHERE id = ?", block.ID)
	}
	for range 2 {
		if ok, err := controller.CollectNext(ctx, metadata.MinimumCollectionGrace); !ok || err != nil {
			t.Fatalf("collect unreferenced generation = %t, %v", ok, err)
		}
	}
	if ok, err := controller.CollectNext(ctx, metadata.MinimumCollectionGrace); ok || err != nil {
		t.Fatalf("shared block was considered for collection = %t, %v", ok, err)
	}
	if len(copies(firstBlock.Blob)) != 0 || len(copies(object.Blocks[1].Blob)) != 2 || len(copies(object.Blocks[2].Blob)) != 0 {
		t.Fatal("collection did not distinguish shared from unreferenced blocks")
	}
	staleNode := indices[0]
	if err := dataStores[staleNode].Put(ctx, firstBlock.Blob, int64(len(samples[0])), bytes.NewReader(samples[0])); !errors.Is(err, node.ErrRetiredBlob) {
		t.Fatalf("stale generation write = %v", err)
	}

	sharedPath := "/v1/buckets/archive-files/object?key=samples%2Fzz.bin"
	body, _ = get(http.MethodGet, sharedPath, "", "", http.StatusOK)
	if digest(body) != digest(samples[1]) {
		t.Fatal("shared version changed after collection")
	}
	if _, err := store.StartDrain(ctx, nodeNames[0]); !errors.Is(err, metadata.ErrDrainApprovalRequired) {
		t.Fatalf("unrequested node drain was accepted: %v", err)
	}
	const drainReason = "replace the fixture node"
	pending, err := store.RequestDrain(ctx, nodeNames[0], drainReason)
	if err != nil || pending.State != "pending_approval" || pending.Requester == nil || pending.Reason == nil || *pending.Reason != drainReason || pending.Approver != nil {
		t.Fatalf("node drain request = %+v, %v", pending, err)
	}
	if _, found, err := store.ClaimDrain(ctx); found || err != nil {
		t.Fatalf("maintenance claimed an unapproved migration: %t, %v", found, err)
	}
	if _, err := store.RequestDrain(ctx, nodeNames[0], "different reason"); !errors.Is(err, metadata.ErrConflict) {
		t.Fatalf("original retirement reason was not protected: %v", err)
	}
	if drain, err := store.StartDrain(ctx, nodeNames[0]); err != nil || drain.State != "draining" || drain.Approver == nil || drain.Approved == nil {
		t.Fatalf("start node drain = %+v, %v", drain, err)
	}
	var drained metadata.DrainStatus
	for range 32 {
		drained, _, err = controller.DrainNext(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if drained.State == "retired" {
			break
		}
	}
	if drained.State != "retired" || drained.Remaining != 0 || drained.Requester == nil || drained.Approver == nil || len(copies(object.Blocks[1].Blob)) != 2 {
		t.Fatalf("drain lost a verified active replacement = %+v", drained)
	}
	var failedDigests []string
	for _, index := range copies(object.Blocks[1].Blob) {
		failedDigests = append(failedDigests, damage(object.Blocks[1].Blob, index))
	}
	slices.Sort(failedDigests)
	failed := checkOne(object.Blocks[1])
	if failed.State != "unrecoverable" || failed.Healthy != 0 {
		t.Fatalf("all copies damaged = %+v", failed)
	}
	get(http.MethodGet, sharedPath, "bytes=0-99", "", http.StatusServiceUnavailable)
	integrity = metadata.Integrity{}
	request(http.MethodGet, "/v1/buckets/archive-files/integrity?key=samples%2Fzz.bin", nil, "", http.StatusOK, &integrity)
	if len(integrity.Parts) != 1 || integrity.Parts[0].State == nil || *integrity.Parts[0].State != "unrecoverable" {
		t.Fatalf("integrity state = %+v", integrity)
	}
	verifyMismatch(integrity.Parts[0], object.Blocks[1], failed, failed.Attempt, failedDigests)
	runDRBrowser(t, "integrity", server, credential.Token, integrity.Version.ID,
		"OBJECT_STORAGE_BROWSER_BUCKET=archive-files", "OBJECT_STORAGE_BROWSER_INTEGRITY_KEY=samples/zz.bin",
		"OBJECT_STORAGE_BROWSER_INTEGRITY_PART=1", "OBJECT_STORAGE_BROWSER_INTEGRITY_STATE=无可用副本",
		fmt.Sprintf("OBJECT_STORAGE_BROWSER_INTEGRITY_ATTEMPT=%d", failed.Attempt),
		fmt.Sprintf("OBJECT_STORAGE_BROWSER_MISMATCH_ATTEMPT=%d", failed.Attempt),
		"OBJECT_STORAGE_BROWSER_INTEGRITY_EXPECTED="+hex.EncodeToString(object.Blocks[1].Blob.Digest[:]),
		"OBJECT_STORAGE_BROWSER_INTEGRITY_OBSERVED="+strings.Join(failedDigests, ","))
	var events []metadata.AuditEvent
	request(http.MethodGet, "/v1/audit", nil, "", http.StatusOK, &events)
	foundPrune := false
	for _, event := range events {
		foundPrune = foundPrune || (event.Type == "version_pruned" && event.TargetID == receipts[0].ID)
	}
	if !foundPrune {
		t.Fatal("version pruning was not audited")
	}
	batchPath := "/v1/buckets/archive-files/delete-batches/receipt-check"
	selection := map[string][]metadata.DeleteBatchItem{"items": {
		{Key: interrupted.ObjectKey, ExpectedVersion: retried.ID},
		{Key: "samples/zz.bin", ExpectedVersion: receipts[0].ID},
		{Key: "missing.bin", ExpectedVersion: retried.ID},
	}}
	var batch metadata.DeleteBatch
	request(http.MethodPut, batchPath, encode(selection), "", http.StatusOK, &batch)
	if batch.State != "prepared" || len(batch.Items) != 3 || batch.Items[0].State != "not_started" || batch.CredentialID != credential.ID {
		t.Fatalf("invalid prepared receipt: %+v", batch)
	}
	if err := exchangeAs(reader.Token, http.MethodGet, batchPath, nil, "", http.StatusForbidden, nil); err != nil {
		t.Fatal(err)
	}
	writer, err := store.IssueCredential(ctx, tenant.Name, "archive-files", "sample-writer", metadata.Write, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := exchangeAs(writer.Token, http.MethodPost, batchPath+"/execute", nil, "", http.StatusNotFound, nil); err != nil {
		t.Fatal(err)
	}
	loseBatchReceipt.Store(true)
	if err := exchange(http.MethodPost, batchPath+"/execute", nil, "", http.StatusOK, nil); err == nil {
		t.Fatal("batch fixture did not lose the response")
	}
	request(http.MethodGet, batchPath, nil, "", http.StatusOK, &batch)
	if batch.State != "completed" || batch.Items[0].VersionID == 0 || batch.Items[0].Revision != 2 || batch.Items[0].State != "succeeded" ||
		batch.Items[1].Reason != "VERSION_CONDITION_FAILED" || batch.Items[2].Reason != "NOT_FOUND" {
		t.Fatalf("incorrect recovered batch: %+v", batch)
	}
	var replayBatch metadata.DeleteBatch
	request(http.MethodPost, batchPath+"/execute", nil, "", http.StatusOK, &replayBatch)
	if !bytes.Equal(encode(batch), encode(replayBatch)) {
		t.Fatalf("execution replay changed the original receipt: %+v and %+v", batch, replayBatch)
	}
	request(http.MethodPut, batchPath, encode(selection), "", http.StatusOK, &replayBatch)
	if !bytes.Equal(encode(batch), encode(replayBatch)) {
		t.Fatalf("preparation replay changed the processed receipt: %+v and %+v", batch, replayBatch)
	}
	selection["items"][1].ExpectedVersion = retried.ID
	request(http.MethodPut, batchPath, encode(selection), "", http.StatusConflict, nil)
	var listed []metadata.DeleteBatchSummary
	request(http.MethodGet, "/v1/buckets/archive-files/delete-batches", nil, "", http.StatusOK, &listed)
	if len(listed) != 1 || listed[0].ID != batch.ID || listed[0].HandledItems != 3 {
		t.Fatalf("unexpected batch history: %+v", listed)
	}
	request(http.MethodGet, "/v1/audit", nil, "", http.StatusOK, &events)
	count := 0
	for _, event := range events {
		if event.Type == "object_deleted" && event.TargetID == batch.Items[0].VersionID && event.CredentialID != nil && *event.CredentialID == credential.ID {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected one deletion audit event by the executing credential, got %d", count)
	}
	t.Logf("batch %d recovered after a lost HTTP response; one marker, two rejected versions and one audit", batch.ID)
	t.Log("12 MiB logical / 24 MiB healthy physical; expired history collected only unshared generations; node drained; damage without a verified source reported explicitly")
}
