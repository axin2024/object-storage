package cluster

import (
	"context"
	"errors"
	"slices"
	"sort"

	"github.com/axin2024/object-storage/internal/metadata"
)

type PhysicalReplicaUsage struct {
	Versions []uint64 `json:"version_ids"`
	Block    uint64   `json:"block_id"`
	Node     string   `json:"node"`
	Site     string   `json:"site"`
	Zone     string   `json:"failure_domain"`
	Pool     string   `json:"pool"`
	Class    string   `json:"attribution"`
	Bytes    int64    `json:"verified_bytes"`
	Verified bool     `json:"verified"`
}

type PhysicalUsage struct {
	Logical       int64                  `json:"customer_logical_bytes"`
	Physical      int64                  `json:"verified_physical_bytes"`
	Temporary     int64                  `json:"migration_bytes"`
	Backup        int64                  `json:"backup_bytes"`
	Authoritative int64                  `json:"authoritative_bytes"`
	Complete      bool                   `json:"complete"`
	Versions      []metadata.Version     `json:"versions"`
	Locations     []PhysicalReplicaUsage `json:"locations"`
}

// PhysicalUsage measures the selected live heads. A block shared by multiple
// versions counts once per node even when it occurs several times in a manifest.
func (c *Controller) PhysicalUsage(ctx context.Context, p metadata.Principal, bucket, prefix string) (PhysicalUsage, error) {
	report := PhysicalUsage{Complete: true, Locations: []PhysicalReplicaUsage{}, Versions: []metadata.Version{}}
	b, err := c.store.PhysicalHeads(ctx, p, bucket, prefix)
	if err != nil {
		return report, err
	}
	if b.NextCursor != "" {
		return report, metadata.ErrInvalid
	}
	type identity struct{ block, node uint64 }
	locations := map[identity]*PhysicalReplicaUsage{}
	rank := map[string]int{"migration": 0, "backup": 1, "authority": 2}
	for _, v := range b.Items {
		obj, err := c.store.Object(ctx, p, bucket, v.ObjectKey, v.ID, true)
		if err != nil {
			return report, err
		}
		staging, err := c.store.PendingPhysicalPools(ctx, p, bucket, v.ID)
		if err != nil {
			return report, err
		}
		report.Logical += v.Bytes
		report.Versions = append(report.Versions, v)
		for _, part := range obj.Blocks {
			replicas, err := c.store.ReplicaCandidates(ctx, part.ID)
			if err != nil {
				return report, err
			}
			for _, r := range replicas {
				if r.State == "" || r.State == "deleted" {
					continue
				}
				role := "backup"
				if (obj.PhysicalPool == "" && r.Medium != "cold") || (obj.PhysicalPool != "" && obj.PhysicalPool == r.Pool) {
					role = "authority"
				} else if staging[r.Pool] {
					role = "migration"
				}
				k := identity{part.ID, r.Node.ID}
				if current := locations[k]; current != nil {
					if !slices.Contains(current.Versions, v.ID) {
						current.Versions = append(current.Versions, v.ID)
					}
					if rank[role] > rank[current.Class] {
						current.Class = role
					}
					continue
				}
				placement := &PhysicalReplicaUsage{Versions: []uint64{v.ID}, Block: part.ID, Node: r.Node.Name, Site: r.Site, Zone: r.Node.Zone, Pool: r.Pool, Class: role}
				client, err := c.client(r.Node)
				if err != nil {
					return report, err
				}
				err = client.Verify(ctx, part.Blob, part.Size)
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return report, err
				}
				if err == nil {
					placement.Verified = true
					placement.Bytes = part.Size
				} else {
					report.Complete = false
				}
				locations[k] = placement
			}
		}
	}
	for _, r := range locations {
		report.Locations = append(report.Locations, *r)
		report.Physical += r.Bytes
		switch r.Class {
		case "authority":
			report.Authoritative += r.Bytes
		case "backup":
			report.Backup += r.Bytes
		case "migration":
			report.Temporary += r.Bytes
		}
	}
	sort.Slice(report.Locations, func(i, j int) bool {
		a, b := report.Locations[i], report.Locations[j]
		if a.Block != b.Block {
			return a.Block < b.Block
		}
		return a.Node < b.Node
	})
	return report, nil
}
