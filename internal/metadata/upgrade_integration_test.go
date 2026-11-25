package metadata

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"strings"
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
	for range 2 {
		version, err := Migrate(dsn)
		if err != nil || version != SchemaVersion {
			t.Fatalf("upgrade or no-op replay = %d, %v", version, err)
		}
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
	t.Logf("schema 2 → 3 → %d retained an open upload, published version %d, completion receipt and block %d", SchemaVersion, published.ID, stage.Block.ID)
}
