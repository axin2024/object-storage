package metadata

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/axin2024/object-storage/internal/node"
)

type ReplicaManifest struct {
	Sequence  uint64        `json:"source_seq"`
	Key       string        `json:"object_key"`
	Kind      string        `json:"kind"`
	Size      int64         `json:"bytes"`
	SHA256    *string       `json:"sha256,omitempty"`
	CreatedAt time.Time     `json:"created_at"`
	PrunedAt  *time.Time    `json:"pruned_at,omitempty"`
	Parts     []ReplicaPart `json:"parts,omitempty"`
}

type ReplicaPart struct {
	Size   int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

type ReplicaExport struct {
	Manifest ReplicaManifest
	Blocks   []ManifestBlock
}

type ReplicaReceipt struct {
	Sequence     uint64 `json:"source_seq"`
	Missing      []int  `json:"missing_parts"`
	Checkpoint   uint64 `json:"checkpoint_seq"`
	LocalVersion uint64 `json:"version_id,omitempty"`
	Ack          string `json:"ack,omitempty"`
}

type ReplicaRequest struct {
	Pair      string    `json:"pair_id"`
	Epoch     uint64    `json:"write_epoch"`
	Operation string    `json:"operation"`
	Sequence  uint64    `json:"source_seq"`
	Part      int       `json:"part_number,omitempty"`
	Digest    string    `json:"digest,omitempty"`
	ExpiresAt time.Time `json:"expires_at"`
}

type replicaAck struct {
	Pair       string `json:"pair_id"`
	Epoch      uint64 `json:"write_epoch"`
	Checkpoint uint64 `json:"checkpoint_seq"`
}

var ErrReplicaSequence = errors.New("replication sequence is out of range or is not the next verified version")

func (m ReplicaManifest) Digest() (string, error) {
	_, digest, err := m.validate()
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), nil
}

func (m ReplicaManifest) validate() (json.RawMessage, [sha256.Size]byte, error) {
	if m.Sequence == 0 || !validObjectKey(m.Key) || m.Size < 0 || m.CreatedAt.IsZero() || m.CreatedAt.Year() < 1000 ||
		m.CreatedAt.Year() > 9999 || (m.PrunedAt != nil && (m.PrunedAt.Before(m.CreatedAt) || m.PrunedAt.Year() > 9999)) {
		return nil, [sha256.Size]byte{}, ErrInvalid
	}
	switch m.Kind {
	case "delete_marker":
		if m.Size != 0 || m.SHA256 != nil || len(m.Parts) != 0 {
			return nil, [sha256.Size]byte{}, ErrInvalid
		}
	case "object":
		retained := m.PrunedAt == nil
		if m.SHA256 == nil || (retained && (len(m.Parts) == 0 || len(m.Parts) > 10000)) || (!retained && len(m.Parts) != 0) {
			return nil, [sha256.Size]byte{}, ErrInvalid
		}
		if _, err := replicaDigest(*m.SHA256); err != nil {
			return nil, [sha256.Size]byte{}, err
		}
		var size int64
		for _, part := range m.Parts {
			if _, err := replicaDigest(part.SHA256); err != nil || part.Size < 0 || part.Size > node.MaxBlobSize || part.Size > m.Size-size {
				return nil, [sha256.Size]byte{}, ErrInvalid
			}
			size += part.Size
		}
		if retained && size != m.Size {
			return nil, [sha256.Size]byte{}, ErrInvalid
		}
	default:
		return nil, [sha256.Size]byte{}, ErrInvalid
	}
	m.CreatedAt = m.CreatedAt.UTC().Truncate(time.Microsecond)
	if m.PrunedAt != nil {
		at := m.PrunedAt.UTC().Truncate(time.Microsecond)
		m.PrunedAt = &at
	}
	raw, err := json.Marshal(m)
	return raw, sha256.Sum256(raw), err
}

func replicaDigest(encoded string) ([sha256.Size]byte, error) {
	var digest [sha256.Size]byte
	if len(encoded) != sha256.Size*2 {
		return digest, ErrInvalid
	}
	n, err := hex.Decode(digest[:], []byte(encoded))
	if err != nil || n != len(digest) || hex.EncodeToString(digest[:]) != encoded {
		return digest, ErrInvalid
	}
	return digest, nil
}

func (s *Store) SourceReplicaVersion(ctx context.Context, principal Principal, bucketName string, sequence uint64) (ReplicaExport, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return ReplicaExport{}, err
	}
	defer tx.Rollback()
	rule, _, err := sourceReplicationRule(ctx, tx, principal, bucketName)
	if err != nil {
		return ReplicaExport{}, err
	}
	version, err := scanVersion(tx.QueryRowContext(ctx, versionSelect+" WHERE v.tenant_id=? AND v.bucket_id=? AND v.bucket_sequence=? AND v.quarantined_at IS NULL",
		rule.TenantID, rule.BucketID, sequence))
	if err != nil {
		return ReplicaExport{}, err
	}
	out := ReplicaExport{Manifest: ReplicaManifest{Sequence: version.sequence, Key: version.ObjectKey, Kind: version.Kind, Size: version.Bytes,
		SHA256: version.SHA256, CreatedAt: version.CreatedAt, PrunedAt: version.PrunedAt}}
	if version.Kind == "object" && version.PrunedAt == nil {
		out.Blocks, err = loadObjectBlocks(ctx, tx, rule.TenantID, version)
		if err != nil {
			return ReplicaExport{}, err
		}
		for _, b := range out.Blocks {
			out.Manifest.Parts = append(out.Manifest.Parts, ReplicaPart{Size: b.Size, SHA256: hex.EncodeToString(b.Blob.Digest[:])})
		}
	}
	return out, tx.Commit()
}

func sourceReplicationRule(ctx context.Context, tx *sql.Tx, principal Principal, bucketName string) (ReplicationRule, siteSigner, error) {
	bucket, _, err := scopedBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return ReplicationRule{}, siteSigner{}, err
	}
	if !principal.CanAdmin(bucket) {
		return ReplicationRule{}, siteSigner{}, ErrForbidden
	}
	rule, signer, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
	if err == nil && (rule.PairedAt == nil || rule.Role != "primary") {
		err = ErrWriteEpoch
	}
	return rule, signer, err
}

func (s *Store) SignReplicaRequest(ctx context.Context, principal Principal, bucketName string, request ReplicaRequest) (string, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	rule, signer, err := sourceReplicationRule(ctx, tx, principal, bucketName)
	if err != nil {
		return "", err
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6)").Scan(&now); err != nil {
		return "", err
	}
	request.Pair, request.Epoch, request.ExpiresAt = rule.ID, rule.WriteEpoch, now.Add(5*time.Minute)
	return signSiteMessage(signer, "replication-request", request)
}

func (s *Store) AuthorizeReplicaRequest(ctx context.Context, pair string, expected ReplicaRequest, signature string) (ReplicaRequest, error) {
	pairID, err := replicaDigest(pair)
	if err != nil {
		return ReplicaRequest{}, ErrNotFound
	}
	rule, _, err := readReplicationRule(s.db.QueryRowContext(ctx, ruleSelect+" WHERE r.pair_id=?", pairID[:]))
	if err != nil {
		return ReplicaRequest{}, err
	}
	var actual ReplicaRequest
	if !verifySiteMessage(rule.Peer, "replication-request", signature, &actual) || actual.Pair != pair || actual.Epoch != rule.WriteEpoch ||
		actual.Operation != expected.Operation || actual.Sequence != expected.Sequence || actual.Part != expected.Part || actual.Digest != expected.Digest {
		return ReplicaRequest{}, ErrNotFound
	}
	if rule.PairedAt == nil || rule.Role != "standby" {
		return ReplicaRequest{}, ErrWriteEpoch
	}
	var now time.Time
	if err := s.db.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6)").Scan(&now); err != nil {
		return ReplicaRequest{}, err
	}
	if !actual.ExpiresAt.After(now) || actual.ExpiresAt.After(now.Add(6*time.Minute)) {
		return ReplicaRequest{}, ErrNotFound
	}
	return actual, nil
}

func (s *Store) ApplyReplicaAcknowledgement(ctx context.Context, principal Principal, bucketName, signature string) (ReplicationRule, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ReplicationRule{}, err
	}
	defer tx.Rollback()
	if _, err := lockReplicationBucket(ctx, tx, principal, bucketName); err != nil {
		return ReplicationRule{}, err
	}
	rule, _, err := sourceReplicationRule(ctx, tx, principal, bucketName)
	if err != nil {
		return ReplicationRule{}, err
	}
	var proof replicaAck
	if !verifySiteMessage(rule.Peer, "replica-ack", signature, &proof) || proof.Pair != rule.ID ||
		proof.Epoch != rule.WriteEpoch || proof.Checkpoint > rule.LocalSequence {
		return ReplicationRule{}, ErrReplicaSequence
	}
	if proof.Checkpoint > rule.Acknowledged {
		if _, err := tx.ExecContext(ctx, `UPDATE storage_replication_rules SET acknowledged_seq=?,last_copied_at=UTC_TIMESTAMP(6),last_error=NULL
			WHERE bucket_id=?`, proof.Checkpoint, rule.BucketID); err != nil {
			return ReplicationRule{}, err
		}
		rule, _, err = readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", rule.BucketID))
		if err != nil {
			return ReplicationRule{}, err
		}
	}
	return rule, tx.Commit()
}

func (s *Store) ReplicaCheckpoint(ctx context.Context, request ReplicaRequest) (ReplicaReceipt, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ReplicaReceipt{}, err
	}
	defer tx.Rollback()
	rule, signer, err := lockReplicaWrite(ctx, tx, request)
	if err != nil {
		return ReplicaReceipt{}, err
	}
	receipt, err := replicaReceipt(ctx, tx, signer, rule, replicaStage{})
	if err != nil {
		return ReplicaReceipt{}, err
	}
	return receipt, tx.Commit()
}

func lockReplicaWrite(ctx context.Context, tx *sql.Tx, request ReplicaRequest) (ReplicationRule, siteSigner, error) {
	key, err := replicaDigest(request.Pair)
	if err != nil {
		return ReplicationRule{}, siteSigner{}, ErrNotFound
	}
	var tenant, bucket uint64
	err = tx.QueryRowContext(ctx, "SELECT tenant_id,bucket_id FROM storage_replication_rules WHERE pair_id=?", key[:]).Scan(&tenant, &bucket)
	if err != nil {
		return ReplicationRule{}, siteSigner{}, lookupError("find replica scope", err)
	}
	if err := lockTenant(ctx, tx, tenant); err != nil {
		return ReplicationRule{}, siteSigner{}, err
	}
	if err := lockReplicationTimeline(ctx, tx, bucket); err != nil {
		return ReplicationRule{}, siteSigner{}, err
	}
	rule, signer, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.pair_id=?", key[:]))
	if err == nil && (rule.Role != "standby" || rule.PairedAt == nil || rule.WriteEpoch != request.Epoch) {
		err = ErrWriteEpoch
	}
	if err == nil && (rule.Checkpoint > math.MaxUint64-4096 || request.Sequence > rule.Checkpoint+4096) {
		err = ErrReplicaSequence
	}
	return rule, signer, err
}
