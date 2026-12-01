package metadata

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/axin2024/object-storage/internal/node"
)

var ErrVersionPruned = errors.New("object version data passed its retention deadline")

type ManifestBlock struct {
	Block
	Offset int64
}

type Object struct {
	Version
	Blocks       []ManifestBlock
	Tier         TierState
	PhysicalPool string
}

func (s *Store) Object(ctx context.Context, principal Principal, bucket, key string, versionID uint64, manifest bool) (Object, error) {
	if !validObjectKey(key) {
		return Object{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return Object{}, err
	}
	defer tx.Rollback()
	bucketID, _, err := scopedBucket(ctx, tx, principal, bucket)
	if err != nil {
		return Object{}, err
	}
	version, err := loadObjectVersion(ctx, tx, principal.tenant, bucketID, key, versionID)
	if err != nil {
		return Object{}, err
	}
	object := Object{Version: version}
	if version.Kind == "delete_marker" {
		return object, ErrNotFound
	}
	if version.PrunedAt != nil {
		return object, ErrVersionPruned
	}
	object.Tier, err = tierState(ctx, tx, version.ID)
	if err != nil {
		return Object{}, err
	}
	if manifest {
		err = loadPhysicalManifest(ctx, tx, principal.tenant, &object)
		if err != nil {
			return Object{}, err
		}
	}
	return object, tx.Commit()
}

func loadObjectVersion(ctx context.Context, tx *sql.Tx, tenant, bucket uint64, key string, versionID uint64) (Version, error) {
	return scanVersion(tx.QueryRowContext(ctx, versionSelect+` WHERE h.tenant_id = ? AND h.bucket_id = ?
		AND h.object_key = ? AND v.id = IF(? = 0, h.current_version_id, ?) AND v.quarantined_at IS NULL`, tenant, bucket, key, versionID, versionID))
}

func loadPhysicalManifest(ctx context.Context, tx *sql.Tx, tenant uint64, object *Object) error {
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT p.name FROM physical_version_pools a JOIN storage_pools p ON p.id=a.pool_id WHERE a.version_id=?),'')`,
		object.ID).Scan(&object.PhysicalPool); err != nil {
		return err
	}
	blocks, err := loadObjectBlocks(ctx, tx, tenant, object.Version)
	object.Blocks = blocks
	return err
}

func loadObjectBlocks(ctx context.Context, tx *sql.Tx, tenant uint64, version Version) ([]ManifestBlock, error) {
	rows, err := tx.QueryContext(ctx, `SELECT p.byte_offset, b.id, b.generation, b.digest, b.bytes
		FROM manifest_parts p JOIN blocks b ON b.id = p.block_id WHERE p.version_id = ? AND p.tenant_id = ? ORDER BY p.part_number`, version.ID, tenant)
	if err != nil {
		return nil, fmt.Errorf("read object block manifest: %w", err)
	}
	defer rows.Close()
	var blocks []ManifestBlock
	var expectedOffset int64
	for rows.Next() {
		block := ManifestBlock{Block: Block{Blob: node.Blob{Tenant: tenant}}}
		var digest []byte
		if err := rows.Scan(&block.Offset, &block.ID, &block.Blob.Generation, &digest, &block.Size); err != nil {
			return nil, fmt.Errorf("decode object manifest block: %w", err)
		}
		if block.Offset != expectedOffset || block.Size > version.Bytes-expectedOffset || len(digest) != 32 {
			return nil, errors.New("object manifest contains an inconsistent block extent")
		}
		copy(block.Blob.Digest[:], digest)
		blocks = append(blocks, block)
		expectedOffset += block.Size
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(blocks) == 0 || expectedOffset != version.Bytes {
		return nil, errors.New("object manifest length differs from the version")
	}
	return blocks, nil
}

func (s *Store) DeleteObject(ctx context.Context, principal Principal, bucket, key string, expected *uint64) (Version, error) {
	if !validObjectKey(key) {
		return Version{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Version{}, err
	}
	defer tx.Rollback()
	bucketID, _, err := scopedBucket(ctx, tx, principal, bucket)
	if err != nil {
		return Version{}, err
	}
	if err := authorizeWrite(ctx, tx, principal, bucketID, Write); err != nil {
		return Version{}, err
	}
	if err := lockTenant(ctx, tx, principal.tenant); err != nil {
		return Version{}, err
	}
	if _, err := guardBucketWriter(ctx, tx, bucketID, requestWriteEpoch(ctx), false); err != nil {
		return Version{}, err
	}
	head, err := findOrCreateHead(ctx, tx, principal.tenant, bucketID, key)
	if err != nil {
		return Version{}, err
	}
	if err := checkCondition(head, expected); err != nil {
		return Version{}, err
	}
	version, err := deleteObjectVersion(ctx, tx, principal, head)
	if err != nil {
		return Version{}, err
	}
	return version, tx.Commit()
}

func deleteObjectVersion(ctx context.Context, tx *sql.Tx, principal Principal, head objectHead) (Version, error) {
	if head.current == nil {
		return Version{}, ErrNotFound
	}
	if !head.live {
		return scanVersion(tx.QueryRowContext(ctx, versionSelect+` WHERE v.id = ?`, *head.current))
	}
	version, err := insertVersion(ctx, tx, head, "delete_marker", 0, nil)
	if err != nil {
		return Version{}, err
	}
	if err := writeAudit(ctx, tx, principal.tenant, &principal.credential, "object_deleted", version.ID, version); err != nil {
		return Version{}, err
	}
	return version, nil
}

type ObjectPage struct {
	Items      []Version `json:"items"`
	NextCursor string    `json:"next_cursor,omitempty"`
}

type listCursor struct {
	Bucket    uint64 `json:"b"`
	Watermark uint64 `json:"w"`
	Prefix    string `json:"p"`
	After     string `json:"k"`
	Sequence  uint64 `json:"s,omitempty"`
	Versions  bool   `json:"v,omitempty"`
}

func (s *Store) ListObjects(ctx context.Context, principal Principal, bucket, prefix, cursor string, versions bool, limit int) (ObjectPage, error) {
	return s.listObjects(ctx, principal, bucket, prefix, cursor, versions, limit, false)
}

func (s *Store) PhysicalHeads(ctx context.Context, p Principal, bucket, prefix string) (ObjectPage, error) {
	return s.listObjects(ctx, p, bucket, prefix, "", false, 1000, true)
}

func (s *Store) listObjects(ctx context.Context, principal Principal, bucket, prefix, cursor string, versions bool, limit int, admin bool) (ObjectPage, error) {
	if len(prefix) > 1024 || !utf8.ValidString(prefix) || limit < 1 || limit > 1000 || len(cursor) > 24000 {
		return ObjectPage{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return ObjectPage{}, err
	}
	defer tx.Rollback()
	bucketID, latest, err := scopedBucket(ctx, tx, principal, bucket)
	if err != nil {
		return ObjectPage{}, err
	}
	boundary := listCursor{Bucket: bucketID, Watermark: latest, Prefix: prefix, Versions: versions}
	if admin && !principal.CanAdmin(bucketID) {
		return ObjectPage{}, ErrForbidden
	}
	if cursor != "" {
		data, err := base64.RawURLEncoding.DecodeString(cursor)
		if err != nil || json.Unmarshal(data, &boundary) != nil || boundary.Bucket != bucketID || boundary.Prefix != prefix ||
			boundary.Versions != versions || boundary.Watermark > latest || !validObjectKey(boundary.After) || !strings.HasPrefix(boundary.After, prefix) ||
			boundary.Sequence > boundary.Watermark || versions != (boundary.Sequence != 0) {
			return ObjectPage{}, ErrInvalid
		}
	}
	args := []any{principal.tenant, bucketID, []byte(prefix)}
	filter := ` WHERE h.tenant_id = ? AND h.bucket_id = ? AND h.object_key >= ? AND v.quarantined_at IS NULL`
	if upper := prefixCeiling(prefix); upper != nil {
		filter += ` AND h.object_key < ?`
		args = append(args, upper)
	}
	var order string
	if versions {
		filter += ` AND (h.object_key > ? OR (h.object_key = ? AND v.bucket_sequence < ?)) AND v.bucket_sequence <= ?`
		args = append(args, []byte(boundary.After), []byte(boundary.After), boundary.Sequence, boundary.Watermark)
		order = ` ORDER BY h.object_key, v.bucket_sequence DESC LIMIT ?`
	} else {
		filter += ` AND h.object_key > ? AND v.kind = 'object' AND v.bucket_sequence =
			(SELECT prior.bucket_sequence FROM object_versions prior WHERE prior.head_id = h.id AND prior.bucket_sequence <= ? AND prior.quarantined_at IS NULL
			ORDER BY prior.bucket_sequence DESC LIMIT 1)`
		args = append(args, []byte(boundary.After), boundary.Watermark)
		order = ` ORDER BY h.object_key LIMIT ?`
	}
	rows, err := tx.QueryContext(ctx, versionSelect+filter+order, append(args, limit+1)...)
	if err != nil {
		return ObjectPage{}, fmt.Errorf("list bucket objects: %w", err)
	}
	defer rows.Close()
	page := ObjectPage{Items: make([]Version, 0, limit)}
	for rows.Next() {
		item, err := scanVersion(rows)
		if err != nil {
			return ObjectPage{}, err
		}
		if len(page.Items) == limit {
			last := page.Items[limit-1]
			boundary.After = last.ObjectKey
			if versions {
				boundary.Sequence = last.sequence
			}
			data, err := json.Marshal(boundary)
			if err != nil {
				return ObjectPage{}, err
			}
			page.NextCursor = base64.RawURLEncoding.EncodeToString(data)
			break
		}
		page.Items = append(page.Items, item)
	}
	if err := rows.Err(); err != nil {
		return ObjectPage{}, err
	}
	if err := rows.Close(); err != nil {
		return ObjectPage{}, err
	}
	return page, tx.Commit()
}

func scopedBucket(ctx context.Context, tx *sql.Tx, principal Principal, name string) (uint64, uint64, error) {
	if !bucketName.MatchString(name) {
		return 0, 0, ErrInvalid
	}
	if principal.tenant == 0 || principal.credential == 0 {
		return 0, 0, ErrForbidden
	}
	var id, sequence uint64
	err := tx.QueryRowContext(ctx, `SELECT b.id, t.sequence FROM buckets b
		JOIN bucket_timelines t ON t.bucket_id = b.id
		JOIN credentials c ON c.tenant_id = b.tenant_id AND (c.bucket_id IS NULL OR c.bucket_id = b.id)
		WHERE b.tenant_id = ? AND b.name = ? AND c.id = ? AND c.revoked_at IS NULL AND c.expires_at > UTC_TIMESTAMP(6)`,
		principal.tenant, name, principal.credential).Scan(&id, &sequence)
	if err != nil {
		return 0, 0, lookupError("find authorized bucket", err)
	}
	return id, sequence, nil
}

func validObjectKey(key string) bool {
	return key != "" && len(key) <= 1024 && utf8.ValidString(key)
}

func prefixCeiling(prefix string) []byte {
	bound := []byte(prefix)
	for i := len(bound) - 1; i >= 0; i-- {
		if bound[i] < 255 {
			bound[i]++
			return bound[:i+1]
		}
	}
	return nil
}
