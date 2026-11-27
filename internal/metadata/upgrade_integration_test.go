package metadata

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/golang-migrate/migrate/v4"
)

func TestMySQLUpgradePreservesBucketUploadAndVersion(t *testing.T) {
	dsn := os.Getenv("OBJECT_STORAGE_TEST_UPGRADE_DSN")
	if dsn == "" {
		t.Skip("set OBJECT_STORAGE_TEST_UPGRADE_DSN to a fresh, isolated MySQL schema")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(cfg.DBName, "object_storage_test_") ||
		dsn == os.Getenv("OBJECT_STORAGE_TEST_MYSQL_DSN") {
		t.Fatal("the separate upgrade database must start with object_storage_test_")
	}
	advance := func(steps int, expected uint) {
		t.Helper()
		version, dirty, err := applyMigrations(dsn, func(m *migrate.Migrate) error { return m.Steps(steps) })
		if err != nil || version != expected || dirty {
			t.Fatalf("migration to %d = version %d dirty %t error %v", expected, version, dirty, err)
		}
	}
	advance(2, 2)
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := t.Context()
	tenant, err := store.CreateTenant(ctx, "upgraded", 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	credential, err := store.IssueCredential(ctx, tenant.Name, "", "operator", Admin, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	actor, err := store.Authenticate(ctx, credential.Token)
	if err != nil {
		t.Fatal(err)
	}
	size := int64(len("historic sample\n"))
	row, err := store.db.ExecContext(ctx, `INSERT INTO buckets (tenant_id, name, replica_count, write_quorum, upload_ttl_seconds)
		VALUES (?, 'upgrade-files', 1, 1, 3600)`, tenant.ID)
	if err != nil {
		t.Fatal(err)
	}
	bucketID, err := row.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	uploadKey := "00000000000000000000000000000001"
	if _, err := store.db.ExecContext(ctx, `INSERT INTO uploads (upload_key, tenant_id, bucket_id, object_key,
		planned_bytes, reserved_bytes, replica_count, write_quorum, expires_at)
		VALUES (UNHEX(?), ?, ?, 'samples/old.txt', ?, ?, 1, 1, UTC_TIMESTAMP(6) + INTERVAL 1 HOUR)`,
		uploadKey, tenant.ID, bucketID, size, size); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE tenants SET reserved_bytes = ? WHERE id = ?`, size, tenant.ID); err != nil {
		t.Fatal(err)
	}
	advance(1, 3)
	advance(2, 5)
	for range 2 {
		version, err := Migrate(dsn)
		if err != nil || version != SchemaVersion {
			t.Fatalf("upgrade or no-op replay = %d, %v", version, err)
		}
	}
	upload, err := store.GetUpload(ctx, actor, uploadKey)
	if err != nil || upload.ReservedBytes != size || upload.VersionID != nil || upload.ObjectKey != "samples/old.txt" {
		t.Fatalf("old open upload = %+v, %v", upload, err)
	}
	digest := sha256.Sum256([]byte("historic sample\n"))
	stage, err := store.StagePart(ctx, actor, uploadKey, 1, digest, size, nil)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := store.RegisterNode(ctx, "node-upgrade", "fixture-zone", "http://127.0.0.1:59995", 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := store.ClaimReplica(ctx, stage.Block.ID, storage.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.FinishReplica(ctx, lease, "healthy"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ConfirmPart(ctx, actor, stage); err != nil {
		t.Fatal(err)
	}
	request := CompletionRequest{Parts: []CompletionPart{{Number: 1, SHA256: hex.EncodeToString(digest[:])}}}
	plan, err := store.PlanCompletion(ctx, actor, uploadKey, request)
	if err != nil {
		t.Fatal(err)
	}
	published, err := store.PublishCompletion(ctx, actor, plan, digest)
	if err != nil {
		t.Fatal(err)
	}
	object, err := store.Object(ctx, actor, "upgrade-files", upload.ObjectKey, published.ID, true)
	if err != nil || object.ID != published.ID || object.Bytes != size || object.SHA256 == nil ||
		*object.SHA256 != request.Parts[0].SHA256 || len(object.Blocks) != 1 || object.Blocks[0].ID != stage.Block.ID {
		t.Fatalf("upgraded object = %+v, %v", object, err)
	}
	plan, err = store.PlanCompletion(ctx, actor, uploadKey, request)
	if err != nil || plan.Published == nil || plan.Published.ID != published.ID {
		t.Fatalf("upgraded completion receipt = %+v, %v", plan, err)
	}
	claim, ok, err := store.ClaimCheck(ctx)
	if err != nil || !ok || claim.ID != stage.Block.ID || claim.Target != 1 {
		t.Fatalf("upgraded maintenance claim = %+v, %t, %v", claim, ok, err)
	}
	t.Logf("schema 2 → 3 → 5 → %d retained the original open upload and its reservation through publication; version %d, block %d", SchemaVersion, published.ID, stage.Block.ID)
	const batchKey = "upgraded-object"
	prepared, err := store.PrepareDeleteBatch(ctx, actor, "upgrade-files", batchKey, []DeleteBatchItem{
		{Key: upload.ObjectKey, ExpectedVersion: published.ID}, {Key: "absent.txt", ExpectedVersion: published.ID},
	})
	if err != nil || prepared.State != "prepared" {
		t.Fatalf("prepare batch on historical object: %+v, %v", prepared, err)
	}
	if complete, err := store.executeDeleteItem(ctx, actor, "upgrade-files", batchKey); complete || err != nil {
		t.Fatalf("first durable item ended the batch: %t, %v", complete, err)
	}
	peer, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	partial, err := peer.GetDeleteBatch(ctx, actor, "upgrade-files", batchKey)
	if err != nil || partial.State != "in_progress" || partial.Items[0].VersionID == 0 || partial.Items[1].State != "not_started" {
		t.Fatalf("receipt after interruption: %+v, %v", partial, err)
	}
	var workers sync.WaitGroup
	for _, connection := range []*Store{store, peer} {
		workers.Go(func() {
			final, err := connection.ExecuteDeleteBatch(ctx, actor, "upgrade-files", batchKey)
			if err != nil || final.State != "completed" || final.Items[0].VersionID != partial.Items[0].VersionID ||
				final.Items[1].Reason != "NOT_FOUND" {
				t.Errorf("concurrent resume: %+v, %v", final, err)
			}
		})
	}
	workers.Wait()
	if _, err := peer.Object(ctx, actor, "upgrade-files", upload.ObjectKey, 0, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted object is still live: %v", err)
	}
	history, err := peer.ListObjects(ctx, actor, "upgrade-files", "", "", true, 20)
	if err != nil || len(history.Items) != 2 || history.Items[0].ID != partial.Items[0].VersionID || history.Items[1].ID != published.ID {
		t.Fatalf("unexpected history after concurrent retry: %+v, %v", history, err)
	}
	t.Logf("reopened batch %d from a second connection and resumed concurrently without another marker", prepared.ID)
}
