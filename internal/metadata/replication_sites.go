package metadata

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

var (
	ErrSiteUnconfigured = errors.New("initialize this storage site's identity")
	ErrPairOffer        = errors.New("replication offer is invalid or expired")
	ErrWriteEpoch       = errors.New("bucket is not writable under the requested epoch")
)

const replicationHash = "sha256"

type StorageSite struct {
	ID        string `json:"site_id"`
	Region    string `json:"region"`
	PublicKey string `json:"public_key"`
}

type SiteBucket struct {
	StorageSite
	Tenant string `json:"tenant"`
	Bucket string `json:"bucket"`
}

type ReplicationPairInput struct {
	Peer SiteBucket `json:"peer"`
	Role string     `json:"role"`
	Hash string     `json:"hash"`
}

type ReplicationRule struct {
	ID            string     `json:"pair_id"`
	Local         SiteBucket `json:"local"`
	Peer          SiteBucket `json:"peer"`
	Role          string     `json:"role"`
	Revision      uint64     `json:"rule_rev"`
	WriteEpoch    uint64     `json:"write_epoch"`
	Snapshot      uint64     `json:"snapshot_seq"`
	Checkpoint    uint64     `json:"checkpoint_seq"`
	Acknowledged  uint64     `json:"acknowledged_seq"`
	LocalSequence uint64     `json:"local_seq"`
	PairedAt      *time.Time `json:"paired_at,omitempty"`
	LastCopiedAt  *time.Time `json:"last_copied_at,omitempty"`
	LastError     *string    `json:"last_error,omitempty"`
	BucketID      uint64     `json:"-"`
	TenantID      uint64     `json:"-"`
}

type ReplicationOffer struct {
	Rule      ReplicationRule `json:"rule"`
	Ticket    string          `json:"ticket"`
	ExpiresAt time.Time       `json:"expires_at"`
}

type siteSigner struct {
	StorageSite
	private ed25519.PrivateKey
}

const ruleSelect = `SELECT HEX(r.pair_id),r.tenant_id,r.bucket_id,t.name,b.name,s.site_id,s.region,
	s.signing_seed,r.peer_site,r.peer_region,r.peer_tenant,r.peer_bucket,r.peer_public_key,r.role,r.rule_rev,r.write_epoch,
	r.snapshot_seq,r.checkpoint_seq,r.acknowledged_seq,bt.sequence,r.paired_at,r.last_copied_at,r.last_error
	FROM storage_replication_rules r JOIN buckets b ON b.id=r.bucket_id AND b.tenant_id=r.tenant_id
	JOIN tenants t ON t.id=b.tenant_id JOIN bucket_timelines bt ON bt.bucket_id=b.id JOIN storage_site s ON s.singleton=1`

type siteRow interface{ Scan(...any) error }

func (s *Store) InitializeStorageSite(ctx context.Context, site, region string) (StorageSite, error) {
	if !slug.MatchString(site) || !slug.MatchString(region) {
		return StorageSite{}, ErrInvalid
	}
	var seed [ed25519.SeedSize]byte
	rand.Read(seed[:])
	if _, err := s.db.ExecContext(ctx, `INSERT INTO storage_site (singleton,site_id,region,signing_seed) VALUES (1,?,?,?)
		ON DUPLICATE KEY UPDATE singleton=singleton`, site, region, seed[:]); err != nil {
		return StorageSite{}, err
	}
	current, err := readSiteSigner(s.db.QueryRowContext(ctx, "SELECT site_id,region,signing_seed FROM storage_site WHERE singleton=1"))
	if err == nil && (current.ID != site || current.Region != region) {
		err = ErrConflict
	}
	return current.StorageSite, err
}

func (s *Store) StorageSite(ctx context.Context) (StorageSite, error) {
	signer, err := readSiteSigner(s.db.QueryRowContext(ctx, "SELECT site_id,region,signing_seed FROM storage_site WHERE singleton=1"))
	return signer.StorageSite, err
}

func readSiteSigner(row siteRow) (siteSigner, error) {
	var signer siteSigner
	var seed []byte
	if err := row.Scan(&signer.ID, &signer.Region, &seed); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return signer, ErrSiteUnconfigured
		}
		return signer, err
	}
	if len(seed) != ed25519.SeedSize {
		return signer, ErrSiteUnconfigured
	}
	signer.private = ed25519.NewKeyFromSeed(seed)
	signer.PublicKey = base64.RawURLEncoding.EncodeToString(signer.private.Public().(ed25519.PublicKey))
	return signer, nil
}

func readReplicationRule(row siteRow) (ReplicationRule, siteSigner, error) {
	var rule ReplicationRule
	var signer siteSigner
	var seed, peerKey []byte
	if err := row.Scan(&rule.ID, &rule.TenantID, &rule.BucketID, &rule.Local.Tenant, &rule.Local.Bucket, &signer.ID, &signer.Region,
		&seed, &rule.Peer.ID, &rule.Peer.Region, &rule.Peer.Tenant, &rule.Peer.Bucket, &peerKey, &rule.Role, &rule.Revision,
		&rule.WriteEpoch, &rule.Snapshot, &rule.Checkpoint, &rule.Acknowledged, &rule.LocalSequence, &rule.PairedAt, &rule.LastCopiedAt,
		&rule.LastError); err != nil {
		return rule, signer, lookupError("read replication rule", err)
	}
	if len(seed) != ed25519.SeedSize || len(peerKey) != ed25519.PublicKeySize {
		return rule, signer, ErrSiteUnconfigured
	}
	signer.private = ed25519.NewKeyFromSeed(seed)
	signer.PublicKey = base64.RawURLEncoding.EncodeToString(signer.private.Public().(ed25519.PublicKey))
	rule.Local.StorageSite = signer.StorageSite
	rule.Peer.PublicKey = base64.RawURLEncoding.EncodeToString(peerKey)
	rule.ID = strings.ToLower(rule.ID)
	return rule, signer, nil
}

func (s *Store) ReplicationRule(ctx context.Context, principal Principal, bucketName string) (ReplicationRule, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return ReplicationRule{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return ReplicationRule{}, err
	}
	rule, _, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.tenant_id=? AND r.bucket_id=?", principal.tenant, bucket))
	return rule, err
}

type pairTicket struct {
	Pair      string     `json:"pair_id"`
	Issuer    SiteBucket `json:"issuer"`
	Intended  SiteBucket `json:"intended"`
	Role      string     `json:"role"`
	Hash      string     `json:"hash"`
	Snapshot  uint64     `json:"snapshot_seq"`
	ExpiresAt time.Time  `json:"expires_at"`
}

func (s *Store) PrepareReplicationPair(ctx context.Context, principal Principal, bucketName string, input ReplicationPairInput) (ReplicationOffer, error) {
	peerKey, err := parseSiteBucket(input.Peer)
	if err != nil || (input.Role != "primary" && input.Role != "standby") || input.Hash != replicationHash {
		return ReplicationOffer{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ReplicationOffer{}, err
	}
	defer tx.Rollback()
	bucket, err := lockReplicationBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return ReplicationOffer{}, err
	}
	var snapshot uint64
	var now time.Time
	var tenant string
	err = tx.QueryRowContext(ctx, `SELECT bt.sequence,t.name,UTC_TIMESTAMP(6)
		FROM bucket_timelines bt JOIN buckets b ON bt.bucket_id=b.id JOIN tenants t ON t.id=b.tenant_id
		WHERE bt.bucket_id=?`, bucket).Scan(&snapshot, &tenant, &now)
	if err != nil {
		return ReplicationOffer{}, err
	}
	signer, err := readSiteSigner(tx.QueryRowContext(ctx, "SELECT site_id,region,signing_seed FROM storage_site WHERE singleton=1"))
	if err != nil {
		return ReplicationOffer{}, err
	}
	local := SiteBucket{StorageSite: signer.StorageSite, Tenant: tenant, Bucket: bucketName}
	if local.ID == input.Peer.ID || local.PublicKey == input.Peer.PublicKey {
		return ReplicationOffer{}, ErrPairOffer
	}
	pairID := sitePairID(local, input.Peer)
	rule, _, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
	if errors.Is(err, ErrNotFound) {
		if input.Role == "standby" {
			var hasUploads bool
			if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM uploads WHERE bucket_id=? AND state='open')", bucket).
				Scan(&hasUploads); err != nil {
				return ReplicationOffer{}, err
			}
			if snapshot != 0 || hasUploads {
				return ReplicationOffer{}, ErrConflict
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO storage_replication_rules
			(pair_id,tenant_id,bucket_id,peer_site,peer_region,peer_tenant,peer_bucket,peer_public_key,role,snapshot_seq)
			VALUES (?,?,?,?,?,?,?,?,?,?)`, pairID[:], principal.tenant, bucket, input.Peer.ID, input.Peer.Region, input.Peer.Tenant,
			input.Peer.Bucket, peerKey, input.Role, snapshot); err != nil {
			return ReplicationOffer{}, insertError("reserve replication bucket", err)
		}
		rule, _, err = readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
		if err == nil {
			err = writeAudit(ctx, tx, principal.tenant, &principal.credential, "replication_pair_offered", bucket, rule)
		}
	}
	if err != nil {
		return ReplicationOffer{}, err
	}
	if rule.ID != hex.EncodeToString(pairID[:]) || rule.Role != input.Role || rule.WriteEpoch != 1 {
		return ReplicationOffer{}, ErrConflict
	}
	until := now.Add(10 * time.Minute)
	ticket, err := signSiteMessage(signer, "pair-offer", pairTicket{Pair: rule.ID, Issuer: rule.Local, Intended: rule.Peer, Role: rule.Role,
		Hash: replicationHash, Snapshot: rule.Snapshot, ExpiresAt: until})
	if err != nil {
		return ReplicationOffer{}, err
	}
	return ReplicationOffer{Rule: rule, Ticket: ticket, ExpiresAt: until}, tx.Commit()
}

func (s *Store) ConfirmReplicationPair(ctx context.Context, principal Principal, bucketName, ticket string, expected uint64) (ReplicationRule, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ReplicationRule{}, err
	}
	defer tx.Rollback()
	bucket, err := lockReplicationBucket(ctx, tx, principal, bucketName)
	if err != nil {
		return ReplicationRule{}, err
	}
	rule, _, err := readReplicationRule(tx.QueryRowContext(ctx, ruleSelect+" WHERE r.bucket_id=?", bucket))
	if err != nil {
		return ReplicationRule{}, err
	}
	var proof pairTicket
	if !verifySiteMessage(rule.Peer, "pair-offer", ticket, &proof) || proof.Pair != rule.ID || proof.Issuer != rule.Peer ||
		proof.Intended != rule.Local || proof.Hash != replicationHash || rule.WriteEpoch != 1 ||
		!((rule.Role == "primary" && proof.Role == "standby") || (rule.Role == "standby" && proof.Role == "primary")) {
		return ReplicationRule{}, ErrPairOffer
	}
	if rule.PairedAt != nil && (expected == rule.Revision || expected+1 == rule.Revision) {
		return rule, nil
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6)").Scan(&now); err != nil {
		return ReplicationRule{}, err
	}
	if !proof.ExpiresAt.After(now) || proof.ExpiresAt.After(now.Add(11*time.Minute)) {
		return ReplicationRule{}, ErrPairOffer
	}
	if expected != rule.Revision || rule.PairedAt != nil {
		return ReplicationRule{}, ErrConflict
	}
	if rule.Role == "standby" {
		rule.Snapshot = proof.Snapshot
	}
	if _, err := tx.ExecContext(ctx, `UPDATE storage_replication_rules SET rule_rev=rule_rev+1,paired_at=?,snapshot_seq=? WHERE bucket_id=?`,
		now, rule.Snapshot, bucket); err != nil {
		return ReplicationRule{}, err
	}
	rule.Revision++
	rule.PairedAt = &now
	if err := writeAudit(ctx, tx, principal.tenant, &principal.credential, "replication_pair_confirmed", bucket, rule); err != nil {
		return ReplicationRule{}, err
	}
	return rule, tx.Commit()
}

func lockReplicationBucket(ctx context.Context, tx *sql.Tx, principal Principal, name string) (uint64, error) {
	bucket, _, err := scopedBucket(ctx, tx, principal, name)
	if err != nil {
		return 0, err
	}
	if err := authorizeWrite(ctx, tx, principal, bucket, Admin); err != nil {
		return 0, err
	}
	if err := lockTenant(ctx, tx, principal.tenant); err != nil {
		return 0, err
	}
	if err := lockReplicationTimeline(ctx, tx, bucket); err != nil {
		return 0, err
	}
	return bucket, nil
}

func lockReplicationTimeline(ctx context.Context, tx *sql.Tx, bucket uint64) error {
	var seq uint64
	return tx.QueryRowContext(ctx, "SELECT sequence FROM bucket_timelines WHERE bucket_id=? FOR UPDATE", bucket).Scan(&seq)
}

func parseSiteBucket(endpoint SiteBucket) (ed25519.PublicKey, error) {
	key, err := base64.RawURLEncoding.Strict().DecodeString(endpoint.PublicKey)
	if !slug.MatchString(endpoint.ID) || !slug.MatchString(endpoint.Region) || !slug.MatchString(endpoint.Tenant) ||
		!bucketName.MatchString(endpoint.Bucket) || err != nil || len(key) != ed25519.PublicKeySize {
		return nil, ErrInvalid
	}
	return ed25519.PublicKey(key), nil
}

func sitePairID(left, right SiteBucket) [32]byte {
	if left.ID > right.ID {
		left, right = right, left
	}
	raw, _ := json.Marshal([2]SiteBucket{left, right})
	return sha256.Sum256(append([]byte("object-storage/site-pair-v1\x00"), raw...))
}

func signSiteMessage(signer siteSigner, purpose string, value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	signed := append([]byte("object-storage/"+purpose+"/v1\x00"), data...)
	sig := ed25519.Sign(signer.private, signed)
	return base64.RawURLEncoding.EncodeToString(data) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func verifySiteMessage(issuer SiteBucket, purpose, token string, out any) bool {
	if len(token) > 8192 {
		return false
	}
	first, second, found := strings.Cut(token, ".")
	if !found {
		return false
	}
	decoder := base64.RawURLEncoding.Strict()
	data, decodeErr := decoder.DecodeString(first)
	sig, sigErr := decoder.DecodeString(second)
	pub, keyErr := parseSiteBucket(issuer)
	if decodeErr != nil || sigErr != nil || keyErr != nil || !ed25519.Verify(pub, append([]byte("object-storage/"+purpose+"/v1\x00"), data...), sig) {
		return false
	}
	input := json.NewDecoder(bytes.NewReader(data))
	input.DisallowUnknownFields()
	return input.Decode(out) == nil
}
