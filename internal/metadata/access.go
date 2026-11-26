package metadata

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/go-sql-driver/mysql"
)

var (
	ErrInvalid    = errors.New("invalid metadata input")
	ErrNotFound   = errors.New("resource not found")
	ErrConflict   = errors.New("resource already exists")
	ErrForbidden  = errors.New("insufficient permissions")
	ErrCredential = errors.New("invalid or inactive credential")
)

var slug = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)
var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

type Permission string

const (
	Read  Permission = "read"
	Write Permission = "write"
	Admin Permission = "admin"
)

type Principal struct {
	tenant     uint64
	credential uint64
	bucket     uint64
	permission Permission
}

func (p Principal) TenantID() uint64 { return p.tenant }

func (p Principal) CredentialID() uint64 { return p.credential }

func (p Principal) CanWrite(bucket uint64) bool { return p.allows(bucket, Write) }

func (p Principal) CanAdmin(bucket uint64) bool { return p.allows(bucket, Admin) }

func (p Principal) allows(bucket uint64, required Permission) bool {
	if p.tenant == 0 || p.credential == 0 || (p.bucket != 0 && p.bucket != bucket) {
		return false
	}
	return p.permission == required || p.permission == Admin || (p.permission == Write && required == Read)
}

type Credential struct {
	ID         uint64     `json:"id"`
	TenantID   uint64     `json:"tenant_id"`
	BucketID   *uint64    `json:"bucket_id,omitempty"`
	Label      string     `json:"label"`
	Permission Permission `json:"permission"`
	ExpiresAt  time.Time  `json:"expires_at"`
	Token      string     `json:"token"`
}

type Tenant struct {
	ID    uint64 `json:"id"`
	Name  string `json:"name"`
	Quota int64  `json:"quota_bytes"`
}

// Mutations touching both quota and content lock the tenant before blocks or
// object heads. This prevents upgrades from competing for the quota row.
func lockTenant(ctx context.Context, tx *sql.Tx, tenant uint64) error {
	var id uint64
	if err := tx.QueryRowContext(ctx, `SELECT id FROM tenants WHERE id = ? FOR UPDATE`, tenant).Scan(&id); err != nil {
		return lookupError("lock tenant quota", err)
	}
	return nil
}

func (s *Store) CreateTenant(ctx context.Context, name string, quota int64) (Tenant, error) {
	if !slug.MatchString(name) || quota < 1 {
		return Tenant{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Tenant{}, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO tenants (name, quota_bytes) VALUES (?, ?)`, name, quota)
	if err != nil {
		return Tenant{}, insertError("create tenant", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return Tenant{}, err
	}
	tenant := Tenant{ID: uint64(id), Name: name, Quota: quota}
	if err := writeAudit(ctx, tx, tenant.ID, nil, "tenant_created", tenant.ID, map[string]int64{"quota_bytes": quota}); err != nil {
		return Tenant{}, err
	}
	return tenant, tx.Commit()
}

// IssueCredential is reserved for a deployment operator with direct database access.
// Persistent metadata retains the digest, never the clear bearer token.
func (s *Store) IssueCredential(ctx context.Context, tenant, bucket, label string, permission Permission, ttl time.Duration) (Credential, error) {
	if !slug.MatchString(tenant) || !slug.MatchString(label) || (bucket != "" && !bucketName.MatchString(bucket)) ||
		(permission != Read && permission != Write && permission != Admin) || ttl < time.Minute || ttl > 365*24*time.Hour {
		return Credential{}, ErrInvalid
	}
	var raw [32]byte
	rand.Read(raw[:])
	digest := sha256.Sum256(raw[:])
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Credential{}, err
	}
	defer tx.Rollback()
	result := Credential{Label: label, Permission: permission}
	if err := tx.QueryRowContext(ctx, `SELECT id FROM tenants WHERE name = ?`, tenant).Scan(&result.TenantID); err != nil {
		return Credential{}, lookupError("find tenant", err)
	}
	if bucket != "" {
		var id uint64
		if err := tx.QueryRowContext(ctx, `SELECT id FROM buckets WHERE tenant_id = ? AND name = ?`, result.TenantID, bucket).Scan(&id); err != nil {
			return Credential{}, lookupError("find bucket", err)
		}
		result.BucketID = &id
	}
	row, err := tx.ExecContext(ctx, `INSERT INTO credentials (tenant_id, bucket_id, label, permission, digest, expires_at)
		VALUES (?, ?, ?, ?, ?, TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)))`, result.TenantID, result.BucketID, label, permission, digest[:], int64(ttl/time.Second))
	if err != nil {
		return Credential{}, insertError("issue credential", err)
	}
	id, err := row.LastInsertId()
	if err != nil {
		return Credential{}, err
	}
	result.ID = uint64(id)
	if err := tx.QueryRowContext(ctx, `SELECT expires_at FROM credentials WHERE id = ?`, result.ID).Scan(&result.ExpiresAt); err != nil {
		return Credential{}, err
	}
	if err := writeAudit(ctx, tx, result.TenantID, nil, "credential_issued", result.ID, map[string]Permission{"permission": permission}); err != nil {
		return Credential{}, err
	}
	if err := tx.Commit(); err != nil {
		return Credential{}, err
	}
	result.Token = base64.RawURLEncoding.EncodeToString(raw[:])
	return result, nil
}

func (s *Store) Authenticate(ctx context.Context, token string) (Principal, error) {
	if len(token) != 43 {
		return Principal{}, ErrCredential
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(raw) != 32 {
		return Principal{}, ErrCredential
	}
	digest := sha256.Sum256(raw)
	return scanPrincipal(s.db.QueryRowContext(ctx, `SELECT id, tenant_id, COALESCE(bucket_id, 0), permission
		FROM credentials WHERE digest = ? AND revoked_at IS NULL AND expires_at > UTC_TIMESTAMP(6)`, digest[:]))
}

func (s *Store) RevokeCredential(ctx context.Context, tenant string, credential uint64) error {
	if !slug.MatchString(tenant) || credential == 0 {
		return ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var tenantID uint64
	var revoked *time.Time
	if err := tx.QueryRowContext(ctx, `SELECT c.tenant_id, c.revoked_at FROM tenants t JOIN credentials c ON c.tenant_id = t.id
		WHERE t.name = ? AND c.id = ? FOR UPDATE OF c`, tenant, credential).Scan(&tenantID, &revoked); err != nil {
		return lookupError("find credential", err)
	}
	if revoked != nil {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE credentials SET revoked_at = UTC_TIMESTAMP(6) WHERE id = ?`, credential); err != nil {
		return fmt.Errorf("revoke credential: %w", err)
	}
	if err := writeAudit(ctx, tx, tenantID, nil, "credential_revoked", credential, struct{}{}); err != nil {
		return err
	}
	return tx.Commit()
}

func scanPrincipal(row *sql.Row) (Principal, error) {
	var p Principal
	err := row.Scan(&p.credential, &p.tenant, &p.bucket, &p.permission)
	if errors.Is(err, sql.ErrNoRows) {
		return Principal{}, ErrCredential
	}
	if err != nil {
		return Principal{}, fmt.Errorf("resolve credential: %w", err)
	}
	return p, nil
}

func authorizeWrite(ctx context.Context, tx *sql.Tx, principal Principal, bucket uint64, required Permission) error {
	if !principal.allows(bucket, required) {
		return ErrForbidden
	}
	current, err := scanPrincipal(tx.QueryRowContext(ctx, `SELECT id, tenant_id, COALESCE(bucket_id, 0), permission
		FROM credentials WHERE id = ? AND tenant_id = ? AND revoked_at IS NULL AND expires_at > UTC_TIMESTAMP(6) FOR SHARE`, principal.credential, principal.tenant))
	if err != nil {
		return err
	}
	if !current.allows(bucket, required) {
		return ErrForbidden
	}
	return nil
}

func writeAudit(ctx context.Context, tx *sql.Tx, tenant uint64, credential *uint64, event string, target uint64, details any) error {
	value, err := json.Marshal(details)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO audit_events (tenant_id, credential_id, event_type, target_id, details)
		VALUES (?, ?, ?, ?, ?)`, tenant, credential, event, target, value); err != nil {
		return fmt.Errorf("record audit event: %w", err)
	}
	return nil
}

func insertError(operation string, err error) error {
	if duplicate, ok := errors.AsType[*mysql.MySQLError](err); ok && duplicate.Number == 1062 {
		return ErrConflict
	}
	return fmt.Errorf("%s: %w", operation, err)
}

func lookupError(operation string, err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	return fmt.Errorf("%s: %w", operation, err)
}
