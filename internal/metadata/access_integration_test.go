package metadata

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func integrationStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("OBJECT_STORAGE_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set OBJECT_STORAGE_TEST_MYSQL_DSN for MySQL integration tests")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(config.DBName, "object_storage_test_") {
		t.Fatal("the integration database name must start with object_storage_test_")
	}
	for range 2 {
		version, err := Migrate(dsn)
		if err != nil || version != SchemaVersion {
			t.Fatalf("migrate version = %d, error = %v", version, err)
		}
	}
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	if err := store.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	var utc string
	if err := store.db.QueryRowContext(t.Context(), "SELECT @@session.time_zone").Scan(&utc); err != nil || utc != "+00:00" {
		t.Fatalf("session timezone = %q, error = %v", utc, err)
	}
	return store
}

func TestMySQLTenantBucketAndCredentialBoundaries(t *testing.T) {
	store := integrationStore(t)
	ctx := t.Context()
	var suffix [6]byte
	rand.Read(suffix[:])
	nameA, nameB := "alpha-"+hex.EncodeToString(suffix[:]), "beta-"+hex.EncodeToString(suffix[:])
	var owners []Principal
	for _, name := range []string{nameA, nameB} {
		tenant, err := store.CreateTenant(ctx, name, 12<<20)
		if err != nil {
			t.Fatal(err)
		}
		credential, err := store.IssueCredential(ctx, name, "", "administrator", Admin, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		owner, err := store.Authenticate(ctx, credential.Token)
		if err != nil || owner.TenantID() != tenant.ID || owner.CredentialID() != credential.ID {
			t.Fatalf("principal tenant = %d, credential = %d, error = %v", owner.TenantID(), owner.CredentialID(), err)
		}
		owners = append(owners, owner)
	}
	policy := BucketPolicy{Replicas: 2, WriteQuorum: 2, UploadTTL: 3600}
	var buckets []Bucket
	for _, owner := range owners {
		bucket, err := store.CreateBucket(ctx, owner, "shared-docs", policy)
		if err != nil {
			t.Fatal(err)
		}
		buckets = append(buckets, bucket)
	}
	if buckets[0].ID == buckets[1].ID || buckets[0].TenantID == buckets[1].TenantID {
		t.Fatal("same-name buckets did not get separate identities")
	}
	if _, err := store.CreateBucket(ctx, owners[0], "shared-docs", policy); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate bucket error = %v", err)
	}
	if _, err := store.CreateBucket(ctx, owners[0], "unique-alpha", policy); err != nil {
		t.Fatal(err)
	}
	for i, owner := range owners {
		items, err := store.ListBuckets(ctx, owner, "", 1)
		if err != nil || len(items) != 1 || items[0].ID != buckets[i].ID || items[0].Policy != policy {
			t.Fatalf("tenant %d returned buckets %+v, error = %v", owner.TenantID(), items, err)
		}
	}
	items, err := store.ListBuckets(ctx, owners[0], "shared-docs", 1)
	if err != nil || len(items) != 1 || items[0].Name != "unique-alpha" {
		t.Fatalf("bucket continuation = %+v, error = %v", items, err)
	}
	credential, err := store.IssueCredential(ctx, nameA, "shared-docs", "read-application", Read, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := store.Authenticate(ctx, credential.Token)
	if err != nil {
		t.Fatal(err)
	}
	if items, err := store.ListBuckets(ctx, reader, "", 100); err != nil || len(items) != 1 || items[0].ID != buckets[0].ID {
		t.Fatalf("scoped reader returned %+v, error = %v", items, err)
	}
	if _, err := store.CreateBucket(ctx, reader, "forbidden", policy); !errors.Is(err, ErrForbidden) {
		t.Fatalf("read-only bucket change error = %v", err)
	}
	if err := store.RevokeCredential(ctx, nameB, credential.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-tenant credential revoke error = %v", err)
	}
	for range 2 {
		if err := store.RevokeCredential(ctx, nameA, credential.ID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Authenticate(ctx, credential.Token); !errors.Is(err, ErrCredential) {
		t.Fatalf("revoked credential error = %v", err)
	}
	if items, err := store.ListBuckets(ctx, reader, "", 100); err != nil || len(items) != 0 {
		t.Fatalf("revoked principal returned %+v, error = %v", items, err)
	}
	var revocations int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM audit_events
		WHERE tenant_id = ? AND event_type = 'credential_revoked' AND target_id = ?`, reader.TenantID(), credential.ID).Scan(&revocations); err != nil || revocations != 1 {
		t.Fatalf("audit events = %d, error = %v", revocations, err)
	}
	t.Logf("tenant %d bucket %d and tenant %d bucket %d share a name; credential %d revoked once", owners[0].TenantID(), buckets[0].ID, owners[1].TenantID(), buckets[1].ID, credential.ID)
}
