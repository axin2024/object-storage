package metadata

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"testing"
	"time"
)

func TestMySQLUploadQuotaAndExpiration(t *testing.T) {
	store := integrationStore(t)
	ctx := t.Context()
	var nonce [6]byte
	rand.Read(nonce[:])
	name := "upload-" + hex.EncodeToString(nonce[:])
	tenant, err := store.CreateTenant(ctx, name, 12<<20)
	if err != nil {
		t.Fatal(err)
	}
	credential, err := store.IssueCredential(ctx, name, "", "administrator", Admin, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := store.Authenticate(ctx, credential.Token)
	if err != nil {
		t.Fatal(err)
	}
	policy := BucketPolicy{Replicas: 2, WriteQuorum: 2, UploadTTL: 60}
	bucket, err := store.CreateBucket(ctx, owner, "archive-uploads", policy)
	if err != nil {
		t.Fatal(err)
	}
	size := int64(8 << 20)
	type response struct {
		upload Upload
		err    error
	}
	ready := make(chan struct{})
	results := make(chan response, 2)
	for _, key := range []string{"Images/文件.bin", "images/文件.bin"} {
		go func() {
			<-ready
			upload, err := store.BeginUpload(ctx, owner, bucket.Name, key, &size)
			results <- response{upload, err}
		}()
	}
	close(ready)
	var open Upload
	rejected := 0
	for range 2 {
		outcome := <-results
		if errors.Is(outcome.err, ErrQuota) {
			rejected++
		} else if outcome.err != nil {
			t.Fatal(outcome.err)
		} else {
			open = outcome.upload
		}
	}
	if rejected != 1 || open.Key == "" || open.ReservedBytes != size || open.WriteQuorum != 2 {
		t.Fatalf("concurrent reservation rejected = %d, successful upload = %+v", rejected, open)
	}
	readerCredential, err := store.IssueCredential(ctx, name, bucket.Name, "reader", Read, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := store.Authenticate(ctx, readerCredential.Token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.AbortUpload(ctx, reader, open.Key); !errors.Is(err, ErrForbidden) {
		t.Fatalf("read-only upload cancellation error = %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE uploads SET expires_at = UTC_TIMESTAMP(6) - INTERVAL 1 SECOND WHERE id = ?`, open.id); err != nil {
		t.Fatal(err)
	}
	status, err := store.GetUpload(ctx, owner, open.Key)
	if err != nil || !status.Expired || status.State != "open" || status.ObjectKey != open.ObjectKey {
		t.Fatalf("expired session before maintenance = %+v, error = %v", status, err)
	}
	manifest := CompletionRequest{Parts: []CompletionPart{{Number: 1, SHA256: hex.EncodeToString(make([]byte, 32))}}}
	if _, err := store.PlanCompletion(ctx, owner, open.Key, manifest); !errors.Is(err, ErrUploadExpired) {
		t.Fatalf("expired session completion = %v", err)
	}
	settled, err := store.ExpireUpload(ctx)
	if err != nil || !settled {
		t.Fatalf("expiry sweep settled = %t, error = %v", settled, err)
	}
	status, err = store.GetUpload(ctx, owner, open.Key)
	if err != nil || status.State != "expired" || status.ReservedBytes != 0 || status.FinishedAt == nil {
		t.Fatalf("settled session = %+v, error = %v", status, err)
	}
	var reserved int64
	if err := store.db.QueryRowContext(ctx, `SELECT reserved_bytes FROM tenants WHERE id = ?`, tenant.ID).Scan(&reserved); err != nil || reserved != 0 {
		t.Fatalf("reserved bytes = %d, error = %v", reserved, err)
	}
	if retry, err := store.BeginUpload(ctx, owner, bucket.Name, open.ObjectKey, &size); err != nil || retry.Key == open.Key {
		t.Fatalf("retry after reservation release = %+v, error = %v", retry, err)
	}
	t.Logf("tenant %d admitted one of two %d-byte reservations; expired upload %s released its quota", tenant.ID, size, open.Key)
}
