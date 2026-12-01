package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/axin2024/object-storage/internal/node"
)

var (
	ErrReplicaBusy  = errors.New("replica write already leased")
	ErrReplicaLease = errors.New("replica write lease lost")
	ErrNodeCapacity = errors.New("storage node is unavailable for placement")
)

type Node struct {
	ID       uint64     `json:"id"`
	Name     string     `json:"name"`
	Zone     string     `json:"zone"`
	Endpoint string     `json:"endpoint"`
	State    string     `json:"state"`
	Capacity int64      `json:"capacity_bytes"`
	Used     int64      `json:"used_bytes"`
	LastSeen *time.Time `json:"last_seen_at,omitempty"`
}

type Replica struct {
	Node    Node
	State   string
	Attempt uint64
	Pool    string
	Medium  string
	Site    string
	Reserve int64
}

type ReplicaLease struct {
	BlockID  uint64
	NodeID   uint64
	Attempt  uint64
	Existing bool
}

func (s *Store) RegisterNode(ctx context.Context, name, zone, endpoint string, capacity int64) (Node, error) {
	if !slug.MatchString(name) || !slug.MatchString(zone) || endpoint == "" || len(endpoint) > 512 || capacity < 1 {
		return Node{}, ErrInvalid
	}
	endpoint, err := node.Origin(endpoint)
	if err != nil {
		return Node{}, fmt.Errorf("validate storage node endpoint: %w", err)
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO nodes (name, zone, endpoint, capacity_bytes) VALUES (?, ?, ?, ?)`, name, zone, endpoint, capacity)
	if err != nil {
		return Node{}, insertError("register storage node", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return Node{}, err
	}
	return Node{ID: uint64(id), Name: name, Zone: zone, Endpoint: endpoint, Capacity: capacity, State: "active"}, nil
}

const nodeFields = `n.id, n.name, n.zone, n.endpoint, n.state, n.capacity_bytes, n.used_bytes, n.last_seen_at`

func (s *Store) TouchNode(ctx context.Context, nodeID uint64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE nodes SET last_seen_at = UTC_TIMESTAMP(6) WHERE id = ?
		AND (last_seen_at IS NULL OR last_seen_at <= UTC_TIMESTAMP(6) - INTERVAL 1 MINUTE)`, nodeID)
	return err
}

func (s *Store) ReplicaCandidates(ctx context.Context, blockID uint64) ([]Replica, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+nodeFields+`, COALESCE(r.state, ''), COALESCE(r.generation, 0),
		COALESCE(p.name,''),COALESCE(p.medium,'hot'),COALESCE(m.site,''),COALESCE(p.reserve_bytes,0)
		FROM nodes n LEFT JOIN replicas r ON r.node_id = n.id AND r.block_id = ?
		LEFT JOIN storage_pool_nodes m ON m.node_id=n.id LEFT JOIN storage_pools p ON p.id=m.pool_id
		WHERE n.state = 'active' OR (n.state = 'draining' AND r.block_id IS NOT NULL) ORDER BY n.id`, blockID)
	if err != nil {
		return nil, fmt.Errorf("read replica candidates: %w", err)
	}
	defer rows.Close()
	var replicas []Replica
	for rows.Next() {
		var r Replica
		n := &r.Node
		if err := rows.Scan(&n.ID, &n.Name, &n.Zone, &n.Endpoint, &n.State, &n.Capacity, &n.Used, &n.LastSeen, &r.State, &r.Attempt,
			&r.Pool, &r.Medium, &r.Site, &r.Reserve); err != nil {
			return nil, fmt.Errorf("decode replica candidate: %w", err)
		}
		replicas = append(replicas, r)
	}
	return replicas, rows.Err()
}

func (s *Store) ClaimReplica(ctx context.Context, blockID, nodeID uint64) (ReplicaLease, error) {
	return s.ClaimPoolReplica(ctx, blockID, nodeID, "")
}

func (s *Store) ClaimPoolReplica(ctx context.Context, blockID, nodeID uint64, pool string) (ReplicaLease, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ReplicaLease{}, err
	}
	defer tx.Rollback()
	var size int64
	if err := tx.QueryRowContext(ctx, `SELECT bytes FROM blocks WHERE id = ? AND state = 'active' FOR UPDATE`, blockID).Scan(&size); err != nil {
		return ReplicaLease{}, lookupError("lock block for placement", err)
	}
	lease := ReplicaLease{BlockID: blockID, NodeID: nodeID}
	var state string
	var leased bool
	err = tx.QueryRowContext(ctx, `SELECT state, generation, COALESCE(lease_until > UTC_TIMESTAMP(6), FALSE)
		FROM replicas WHERE block_id = ? AND node_id = ?`, blockID, nodeID).Scan(&state, &lease.Attempt, &leased)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return ReplicaLease{}, fmt.Errorf("read replica generation: %w", err)
	}
	switch state {
	case "writing":
		if leased {
			return ReplicaLease{}, ErrReplicaBusy
		}
	case "deleting":
		return ReplicaLease{}, ErrReplicaBusy
	}
	var bytes int64
	if state == "" || state == "deleted" {
		bytes = size
	}
	var active bool
	var free int64
	if err := tx.QueryRowContext(ctx, `SELECT state = 'active', capacity_bytes - used_bytes FROM nodes WHERE id = ? FOR UPDATE`, nodeID).
		Scan(&active, &free); err != nil {
		return ReplicaLease{}, lookupError("lock storage node", err)
	}
	var name, medium string
	var reserve int64
	err = tx.QueryRowContext(ctx, `SELECT p.name,p.medium,p.reserve_bytes FROM storage_pool_nodes m JOIN storage_pools p ON p.id=m.pool_id
		WHERE m.node_id=? FOR SHARE`, nodeID).Scan(&name, &medium, &reserve)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return ReplicaLease{}, err
	}
	if !active || (pool != "" && pool != name) || (pool == "" && medium == "cold") {
		return ReplicaLease{}, ErrNodeCapacity
	}
	if state == "healthy" {
		lease.Existing = true
		return lease, nil
	}
	if bytes > 0 && free-reserve < bytes {
		return ReplicaLease{}, ErrNodeCapacity
	}
	if bytes > 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE nodes SET used_bytes = used_bytes + ? WHERE id = ?`, bytes, nodeID); err != nil {
			return ReplicaLease{}, fmt.Errorf("reserve physical replica bytes: %w", err)
		}
	}
	lease.Attempt++
	if _, err := tx.ExecContext(ctx, `INSERT INTO replicas (block_id, node_id, state, generation, lease_until)
		VALUES (?, ?, 'writing', ?, UTC_TIMESTAMP(6) + INTERVAL 5 MINUTE)
		ON DUPLICATE KEY UPDATE state = 'writing', generation = ?, lease_until = UTC_TIMESTAMP(6) + INTERVAL 5 MINUTE`,
		blockID, nodeID, lease.Attempt, lease.Attempt); err != nil {
		return ReplicaLease{}, fmt.Errorf("claim replica write: %w", err)
	}
	return lease, tx.Commit()
}

func (s *Store) FinishReplica(ctx context.Context, lease ReplicaLease, state string) error {
	if (state != "healthy" && state != "corrupt" && state != "unreachable") || lease.Existing || lease.Attempt == 0 {
		return ErrInvalid
	}
	result, err := s.db.ExecContext(ctx, `UPDATE replicas SET state = ?, lease_until = NULL, checked_at = UTC_TIMESTAMP(6)
		WHERE block_id = ? AND node_id = ? AND generation = ? AND state = 'writing' AND lease_until > UTC_TIMESTAMP(6)`,
		state, lease.BlockID, lease.NodeID, lease.Attempt)
	if err != nil {
		return fmt.Errorf("finish replica verification: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrReplicaLease
	}
	return nil
}

func (s *Store) ObserveReplica(ctx context.Context, blockID uint64, replica Replica, state string) error {
	if state != "healthy" && state != "corrupt" && state != "unreachable" {
		return ErrInvalid
	}
	result, err := s.db.ExecContext(ctx, `UPDATE replicas SET state = ?, checked_at = UTC_TIMESTAMP(6)
		WHERE block_id = ? AND node_id = ? AND generation = ? AND state IN ('healthy', 'corrupt', 'unreachable')`,
		state, blockID, replica.Node.ID, replica.Attempt)
	if err != nil {
		return fmt.Errorf("record replica observation: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrReplicaLease
	}
	return nil
}
