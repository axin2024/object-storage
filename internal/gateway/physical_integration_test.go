package gateway

import (
	"bufio"
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

type corruptFirstByte struct {
	http.ResponseWriter
	changed bool
}

func (w *corruptFirstByte) Write(b []byte) (int, error) {
	if !w.changed && len(b) > 0 {
		b = bytes.Clone(b)
		b[0] ^= 1
		w.changed = true
	}
	return w.ResponseWriter.Write(b)
}

// The parent starts this test in a dedicated OS process for each physical node.
func TestPhysicalNodeProcess(t *testing.T) {
	root := os.Getenv("OBJECT_TEST_NODE_DIR")
	if root == "" {
		t.Skip("started by the physical migration fixture")
	}
	store, err := node.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	handler, err := node.Handler(store, os.Getenv("OBJECT_TEST_NODE_TOKEN"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("http://" + listener.Addr().String())
	err = http.Serve(listener, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := os.Stat(filepath.Join(root, "offline")); err == nil {
			http.Error(w, "node offline", 503)
			return
		}
		if _, err := os.Stat(filepath.Join(root, "damage-read")); err == nil && r.Method == http.MethodGet {
			w = &corruptFirstByte{ResponseWriter: w}
		}
		handler.ServeHTTP(w, r)
	}))
	if err != nil {
		t.Fatal(err)
	}
}

func physicalNodeProcess(t *testing.T, root, token string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPhysicalNodeProcess$")
	cmd.Env = append(os.Environ(), "OBJECT_TEST_NODE_DIR="+root, "OBJECT_TEST_NODE_TOKEN="+token)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "http://127.0.0.1:") {
		t.Fatalf("node startup %q: %v", line, err)
	}
	return strings.TrimSpace(line)
}

func TestMySQLPhysicalMigration(t *testing.T) {
	dsn := os.Getenv("OBJECT_STORAGE_TEST_PHYSICAL_DSN")
	if dsn == "" {
		t.Skip("isolated MySQL fixture required")
	}
	const mib = 1 << 20
	ctx := t.Context()
	site := replicaFixtureWithNode(t, dsn, "north-one", "north", "physical-test", "physical", 32*mib, physicalNodeProcess)
	const hot = "physical-hot"
	const cold = "physical-cold"
	coldDir := t.TempDir()
	token, err := cluster.NodeToken(site.clusterKey, "physical-secondary")
	if err != nil {
		t.Fatal(err)
	}
	coldURL := physicalNodeProcess(t, coldDir, token)
	if _, err := site.store.RegisterNode(ctx, "physical-secondary", "south", coldURL, 16*mib); err != nil {
		t.Fatal(err)
	}
	configure := func(pool, medium string, reserve int64) {
		t.Helper()
		if _, err := site.store.ConfigurePool(ctx, pool, medium, 1, reserve); err != nil {
			t.Fatal(err)
		}
	}
	configure(hot, "hot", 0)
	configure(cold, "cold", 10*mib)
	for _, v := range [][3]string{{hot, "physical-north", "site-north"}, {cold, "physical-secondary", "site-south"}} {
		if _, err := site.store.BindPoolNode(ctx, v[0], v[1], v[2]); err != nil {
			t.Fatal(err)
		}
		if nodes, err := site.store.PoolNodes(ctx, v[0]); err != nil || len(nodes) != 1 || nodes[0].Site != v[2] || nodes[0].Name != v[1] {
			t.Fatalf("pool member %+v %v", nodes, err)
		}
	}
	var versions []metadata.Version
	for i := 0; i < 3; i++ {
		content := bytes.Repeat([]byte{byte(i + 1)}, 4*mib)
		size := int64(len(content))
		key := fmt.Sprintf("archive/data%d", i)
		if i == 2 {
			key = "archive/later"
		}
		upload, err := site.store.BeginUpload(ctx, site.actor, site.Bucket, key, &size)
		if err != nil {
			t.Fatal(err)
		}
		part, err := site.controller.PutPart(ctx, site.actor, upload.Key, cluster.PartInput{Number: 1, Size: size}, bytes.NewReader(content))
		if err != nil {
			t.Fatal(err)
		}
		v, err := site.controller.Complete(ctx, site.actor, upload.Key, metadata.CompletionRequest{Parts: []metadata.CompletionPart{{Number: 1, SHA256: part.SHA256}}})
		if err != nil {
			t.Fatal(err)
		}
		versions = append(versions, v)
	}
	_, err = site.store.SetArchiveProtection(ctx, site.actor, site.Bucket, versions[2].ID, metadata.ArchiveUpdate{FreezeReason: "retain original"})
	if err != nil {
		t.Fatal(err)
	}
	filter := metadata.MigrationFilter{Pool: cold, Prefix: "archive/"}
	preview, err := site.store.PreviewMigration(ctx, site.actor, site.Bucket, filter)
	if err != nil || len(preview.Versions) != 3 || preview.Versions[2].Excluded != "legal_hold" || preview.Logical != 8*mib || preview.CopyBytes != 8*mib || preview.FreeBytes != 6*mib || preview.Blocked == "" {
		t.Fatalf("capacity preview %+v %v", preview, err)
	}
	if _, err = site.store.StartPhysicalMigration(ctx, site.actor, site.Bucket, "move-images", filter); !errors.Is(err, metadata.ErrPoolPlanBlocked) {
		t.Fatalf("capacity rejection %v", err)
	}
	configure(cold, "cold", 8*mib)
	job, err := site.store.StartPhysicalMigration(ctx, site.actor, site.Bucket, "move-images", filter)
	if err != nil {
		t.Fatal(err)
	}
	readFirst := func(pool string) metadata.Object {
		t.Helper()
		v := versions[0]
		obj, err := site.store.Object(ctx, site.actor, site.Bucket, v.ObjectKey, v.ID, true)
		if err != nil || obj.PhysicalPool != pool {
			t.Fatalf("source authority %q expected %q: %v", obj.PhysicalPool, pool, err)
		}
		var out bytes.Buffer
		err = site.controller.StreamObject(ctx, obj, 0, obj.Bytes, &out, nil)
		if err != nil || !bytes.Equal(out.Bytes(), bytes.Repeat([]byte{1}, 4*mib)) {
			t.Fatalf("authority read %d bytes: %v", out.Len(), err)
		}
		return obj
	}
	for _, fault := range []string{"damage-read", "offline"} {
		path := filepath.Join(coldDir, fault)
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
		_, err = site.controller.RunPhysicalMigration(ctx, site.actor, site.Bucket, job.ID)
		if err == nil || (fault == "damage-read" && !errors.Is(err, node.ErrChecksum)) {
			t.Fatalf("missing expected %s failure: %v", fault, err)
		}
		readFirst("")
		if fault == "damage-read" {
			bill, err := site.controller.PhysicalUsage(ctx, site.actor, site.Bucket, "archive/data")
			if err != nil || bill.Temporary != 4*mib || bill.Authoritative != 8*mib || bill.Backup != 0 {
				t.Fatalf("staging accounting %+v %v", bill, err)
			}
		}
		receipt, err := site.store.PhysicalMigration(ctx, site.actor, site.Bucket, job.ID)
		if err != nil || len(receipt.Done) != 0 {
			t.Fatalf("premature switch %+v %v", receipt, err)
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	job, err = site.controller.RunPhysicalMigration(ctx, site.actor, site.Bucket, job.ID)
	if err != nil || len(job.Done) != 2 {
		t.Fatalf("resumed migration %+v %v", job.Done, err)
	}
	obj := readFirst(cold)
	client, err := node.NewClient(coldURL, token)
	if err != nil {
		t.Fatal(err)
	}
	body, err := client.Read(ctx, obj.Blocks[0].Blob, obj.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(body)
	if closeErr := body.Close(); err != nil || closeErr != nil || !bytes.Equal(data, bytes.Repeat([]byte{1}, 4*mib)) {
		t.Fatalf("cold replica bytes %d %v %v", len(data), err, closeErr)
	}
	replay, err := site.store.StartPhysicalMigration(ctx, site.actor, site.Bucket, "move-images", filter)
	if err != nil || replay.ID != job.ID || len(replay.Done) != 2 {
		t.Fatalf("replay %+v %v", replay, err)
	}
	credential, err := site.store.IssueCredential(ctx, site.Tenant, site.Bucket, "tenant-reader", metadata.Read, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := site.store.Authenticate(ctx, credential.Token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := site.controller.RunPhysicalMigration(ctx, reader, site.Bucket, job.ID); !errors.Is(err, metadata.ErrForbidden) {
		t.Fatalf("reader ran migration: %v", err)
	}
	t.Log("one host, two node processes and independent directories; 8 MiB eligible, 6 MiB refused, one locked object; corrupted GET and offline node preserved the old authority; same job resumed and direct cold bytes matched")
	report, err := site.controller.PhysicalUsage(ctx, site.actor, site.Bucket, "archive/data")
	if err != nil || !report.Complete || report.Logical != 8*mib || report.Physical != 16*mib || report.Authoritative != 8*mib || report.Backup != 8*mib || report.Temporary != 0 || len(report.Locations) != 4 {
		t.Fatalf("physical accounting %+v %v", report, err)
	}
	t.Logf("two live versions: customer=%d, verified payload=%d, authority=%d, backup=%d bytes", report.Logical, report.Physical, report.Authoritative, report.Backup)
	lock, err := site.store.SetArchiveProtection(ctx, site.actor, site.Bucket, versions[1].ID, metadata.ArchiveUpdate{FreezeReason: "preserve copy"})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range versions[:2] {
		if _, err = site.store.DeleteObject(ctx, site.actor, site.Bucket, v.ObjectKey, &v.ID); err != nil {
			t.Fatal(err)
		}
	}
	writerCred, err := site.store.IssueCredential(ctx, site.Tenant, site.Bucket, "recovery-applicant", metadata.Write, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := site.store.Authenticate(ctx, writerCred.Token)
	if err != nil {
		t.Fatal(err)
	}
	spec := metadata.RecoveryFilter{Source: "archive/", Target: "recovered/", AsOf: versions[1].CreatedAt, Collision: "skip"}
	proposal, err := site.store.PlanPrefixRecovery(ctx, reader, site.Bucket, "", spec)
	if err != nil || len(proposal.Items) != 2 || proposal.Bytes != 8*mib || proposal.Items[1].SourceID != versions[1].ID {
		t.Fatalf("snapshot %+v %v", proposal, err)
	}
	if _, err = site.store.PlanPrefixRecovery(ctx, reader, site.Bucket, "readonly-request", spec); !errors.Is(err, metadata.ErrForbidden) {
		t.Fatalf("read-only request: %v", err)
	}
	if _, err = site.store.CreateBucket(ctx, site.actor, "physical-foreign", metadata.BucketPolicy{Replicas: 1, WriteQuorum: 1, UploadTTL: 3600}); err != nil {
		t.Fatal(err)
	}
	if _, err = site.store.PlanPrefixRecovery(ctx, writer, "physical-foreign", "escape-bucket", spec); !errors.Is(err, metadata.ErrNotFound) {
		t.Fatalf("cross bucket preview: %v", err)
	}
	one := spec
	one.VersionID = versions[0].ID
	run := func(key string, s metadata.RecoveryFilter) metadata.PrefixRecovery {
		t.Helper()
		j, err := site.store.PlanPrefixRecovery(ctx, writer, site.Bucket, key, s)
		if err != nil {
			t.Fatal(err)
		}
		if err = site.store.ApprovePrefixRecovery(ctx, writer, site.Bucket, j.ID); !errors.Is(err, metadata.ErrForbidden) {
			t.Fatalf("applicant approved: %v", err)
		}
		if _, err = site.controller.RunPrefixRecovery(ctx, writer, site.Bucket, j.ID); !errors.Is(err, metadata.ErrForbidden) {
			t.Fatalf("unapproved run: %v", err)
		}
		if err = site.store.ApprovePrefixRecovery(ctx, site.actor, site.Bucket, j.ID); err != nil {
			t.Fatal(err)
		}
		type outcome struct {
			job metadata.PrefixRecovery
			err error
		}
		result := make(chan outcome, 1)
		go func(id uint64) {
			duplicate, err := site.controller.RunPrefixRecovery(ctx, writer, site.Bucket, id)
			result <- outcome{duplicate, err}
		}(j.ID)
		j, err = site.controller.RunPrefixRecovery(ctx, writer, site.Bucket, j.ID)
		other := <-result
		if err != nil {
			t.Fatal(err)
		}
		if other.err != nil || len(other.job.Items) != len(j.Items) || other.job.Items[len(j.Items)-1] != j.Items[len(j.Items)-1] {
			t.Fatalf("concurrent restore %+v %v", other.job, other.err)
		}
		replay, err := site.controller.RunPrefixRecovery(ctx, writer, site.Bucket, j.ID)
		if err != nil || len(replay.Items) != len(j.Items) || replay.Items[0] != j.Items[0] {
			t.Fatalf("restore replay %+v %v", replay, err)
		}
		return j
	}
	first := run("restore-single", one)
	done := run("restore-all", spec)
	if len(done.Items) != 2 || !done.Items[0].Collision || done.Items[0].Reason != "target_exists" || done.Items[0].TargetID != 0 || done.Items[1].Digest != *versions[1].SHA256 {
		t.Fatalf("recovery receipt %+v", done)
	}
	for i, item := range []metadata.RecoveryItem{first.Items[0], done.Items[1]} {
		obj, err := site.store.Object(ctx, reader, site.Bucket, item.Target, 0, true)
		if err != nil || obj.ID != item.TargetID || obj.PhysicalPool != cold || obj.Bytes != versions[i].Bytes {
			t.Fatalf("target %d %+v %v", i, obj.Version, err)
		}
		var out bytes.Buffer
		if err = site.controller.StreamObject(ctx, obj, 0, obj.Bytes, &out, nil); err != nil || !bytes.Equal(out.Bytes(), bytes.Repeat([]byte{byte(i + 1)}, 4*mib)) {
			t.Fatalf("restored data %d %v", i, err)
		}
	}
	targetLock, err := site.store.ArchiveProtection(ctx, site.actor, site.Bucket, done.Items[1].TargetID)
	if err != nil || targetLock.ID == lock.ID || targetLock.Reason == nil || *targetLock.Reason != *lock.Reason || !targetLock.FrozenAt.Equal(*lock.FrozenAt) {
		t.Fatalf("restored protection %+v %v", targetLock, err)
	}
	t.Log("deletion-time snapshot contained two versions and excluded later content; one collision skipped, one new version committed; both destination files matched originals and copied hold persisted")
	if os.Getenv("OBJECT_STORAGE_BROWSER_EXECUTABLE") != "" {
		server := httptest.NewServer(Handler(site.store, site.controller, slog.Default()))
		defer server.Close()
		cmd := exec.CommandContext(ctx, "node", filepath.Join("..", "..", "scripts", "test-physical-browser.cjs"))
		cmd.Env = append(os.Environ(), "OBJECT_STORAGE_TEST_URL="+server.URL, "PHYSICAL_ADMIN="+site.token, "PHYSICAL_WRITER="+writerCred.Token,
			"PHYSICAL_BUCKET="+site.Bucket, "PHYSICAL_SNAPSHOT="+spec.AsOf.Format(time.RFC3339Nano), fmt.Sprintf("PHYSICAL_VERSION=%d", versions[0].ID))
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("physical browser: %s %v", out, err)
		}
		t.Log(string(out))
	}
	// Isolate the worker side of the approved decommissioning workflow. Its
	// operator-request/approval boundary is tested by the separate process demo.
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	toDrain := func() {
		if _, err := db.ExecContext(ctx, "UPDATE nodes SET state='draining',next_drain_at=UTC_TIMESTAMP(6),drain_cursor=0 WHERE name='physical-north'"); err != nil {
			t.Fatal(err)
		}
	}
	hotNodes, err := site.store.PoolNodes(ctx, hot)
	if err != nil || len(hotNodes) != 1 {
		t.Fatal(err)
	}
	hotToken, err := cluster.NodeToken(site.clusterKey, "physical-north")
	if err != nil {
		t.Fatal(err)
	}
	hotClient, err := node.NewClient(hotNodes[0].Endpoint, hotToken)
	if err != nil {
		t.Fatal(err)
	}
	toDrain()
	configure(cold, "cold", 8*mib)
	if _, err := site.store.ConfigurePool(ctx, cold, "cold", 2, 8*mib); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := site.controller.DrainNext(ctx); !ok || err != nil {
		t.Fatalf("minimum guard worker %v %v", ok, err)
	}
	if err := hotClient.Verify(ctx, obj.Blocks[0].Blob, obj.Bytes); err != nil {
		t.Fatal("removed below minimum: ", err)
	}
	configure(cold, "cold", 8*mib)
	toDrain()
	if _, ok, err := site.controller.DrainNext(ctx); !ok || err != nil {
		t.Fatalf("safe cleanup worker %v %v", ok, err)
	}
	if err := hotClient.Verify(ctx, obj.Blocks[0].Blob, obj.Bytes); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired hot copy still present: %v", err)
	}
	readFirst(cold)
	t.Log("minimum of two independent target replicas prevented cleanup; with minimum one the drain worker removed the old hot file and the authoritative cold bytes remained intact")
}
