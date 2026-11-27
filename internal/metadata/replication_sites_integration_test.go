package metadata

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestMySQLReplicationPairAndWriteEpoch(t *testing.T) {
	dsn := os.Getenv("OBJECT_STORAGE_TEST_PEER_DSN")
	if dsn == "" {
		t.Skip("set OBJECT_STORAGE_TEST_PEER_DSN to a separate MySQL schema")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(config.DBName, "object_storage_test_") || dsn == os.Getenv("OBJECT_STORAGE_TEST_MYSQL_DSN") ||
		dsn == os.Getenv("OBJECT_STORAGE_TEST_UPGRADE_DSN") {
		t.Fatal("expected an isolated replication peer database")
	}
	primary := integrationStore(t)
	if _, err := Migrate(dsn); err != nil {
		t.Fatal(err)
	}
	peer, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	ctx := t.Context()
	create := func(s *Store, site, region, bucket string) (Principal, SiteBucket) {
		t.Helper()
		identity, err := s.InitializeStorageSite(ctx, site, region)
		if err != nil {
			t.Fatal(err)
		}
		tenant, err := s.CreateTenant(ctx, "paired-company", 16<<20)
		if err != nil {
			t.Fatal(err)
		}
		credential, err := s.IssueCredential(ctx, tenant.Name, "", "pairing-admin", Admin, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		actor, err := s.Authenticate(ctx, credential.Token)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.CreateBucket(ctx, actor, bucket, BucketPolicy{Replicas: 1, WriteQuorum: 1, UploadTTL: 3600}); err != nil {
			t.Fatal(err)
		}
		return actor, SiteBucket{StorageSite: identity, Tenant: tenant.Name, Bucket: bucket}
	}
	a, source := create(primary, "north-one", "north", "media-source")
	b, target := create(peer, "south-one", "south", "media-target")
	if _, err := primary.PrepareReplicationPair(ctx, a, source.Bucket, ReplicationPairInput{
		Peer: source, Role: "standby", Hash: "sha256",
	}); !errors.Is(err, ErrPairOffer) {
		t.Fatalf("same site pointed back at the source: %v", err)
	}
	old, err := primary.BeginUpload(ctx, a, source.Bucket, "in-flight", nil)
	if err != nil || old.WriteEpoch != 0 {
		t.Fatalf("prepare pre-upgrade pending upload: %+v %v", old, err)
	}
	offerA, err := primary.PrepareReplicationPair(ctx, a, source.Bucket, ReplicationPairInput{Peer: target, Role: "primary", Hash: "sha256"})
	if err != nil {
		t.Fatal(err)
	}
	offerB, err := peer.PrepareReplicationPair(ctx, b, target.Bucket, ReplicationPairInput{Peer: source, Role: "standby", Hash: "sha256"})
	if err != nil || offerA.Rule.ID != offerB.Rule.ID {
		t.Fatalf("independent sites did not agree on pair: %+v / %+v %v", offerA.Rule, offerB.Rule, err)
	}
	if _, err := peer.PrepareReplicationPair(ctx, b, target.Bucket, ReplicationPairInput{
		Peer: source, Role: "primary", Hash: "sha256",
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("reverse copying rule formed a cycle: %v", err)
	}
	if _, err := primary.ConfirmReplicationPair(ctx, a, source.Bucket, offerA.Ticket, 1); !errors.Is(err, ErrPairOffer) {
		t.Fatalf("source verified its own ticket as remote: %v", err)
	}
	ruleA, err := primary.ConfirmReplicationPair(ctx, a, source.Bucket, offerB.Ticket, 1)
	if err != nil || ruleA.Revision != 2 || ruleA.Role != "primary" || ruleA.PairedAt == nil {
		t.Fatalf("source pairing: %+v %v", ruleA, err)
	}
	ruleB, err := peer.ConfirmReplicationPair(ctx, b, target.Bucket, offerA.Ticket, 1)
	if err != nil || ruleB.Revision != 2 || ruleB.Role != "standby" || ruleB.PairedAt == nil {
		t.Fatalf("target pairing: %+v %v", ruleB, err)
	}
	if _, err := peer.BeginUpload(WithWriteEpoch(ctx, 1), b, target.Bucket, "denied", nil); !errors.Is(err, ErrWriteEpoch) {
		t.Fatalf("standby became writable: %v", err)
	}
	if _, err := primary.BeginUpload(ctx, a, source.Bucket, "epoch-missing", nil); !errors.Is(err, ErrWriteEpoch) {
		t.Fatalf("source opened a new upload without epoch: %v", err)
	}
	fresh, err := primary.BeginUpload(WithWriteEpoch(ctx, 1), a, source.Bucket, "fresh-epoch", nil)
	if err != nil || fresh.WriteEpoch != 1 || fresh.Key == old.Key {
		t.Fatalf("new source upload: %+v %v", fresh, err)
	}
	wrongBucket, err := primary.CreateBucket(ctx, a, "wrong-bucket", BucketPolicy{Replicas: 1, WriteQuorum: 1, UploadTTL: 3600})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := primary.ConfirmReplicationPair(ctx, a, wrongBucket.Name, offerB.Ticket, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("peer offer escaped its original bucket: %v", err)
	}
	buckets, err := peer.ListBuckets(ctx, b, "", 2)
	if err != nil || len(buckets) != 1 || buckets[0].Writable || !buckets[0].Managed || buckets[0].WriteEpoch != 1 {
		t.Fatalf("workbench's standby bucket permissions: %+v %v", buckets, err)
	}
	t.Logf("pair=%s primary=%s standby=%s revision=%d epoch=%d", ruleA.ID, source.ID, target.ID, ruleA.Revision, fresh.WriteEpoch)
}
