package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"strconv"
	"time"

	"github.com/axin2024/object-storage/internal/metadata"
)

func runMetadata(ctx context.Context, command string, args []string) error {
	dsn := os.Getenv("OBJECT_STORAGE_MYSQL_DSN")
	if command == "migrate" {
		if len(args) != 0 {
			return errors.New("usage: object-storage migrate")
		}
		version, err := metadata.Migrate(dsn)
		return metadataResult(map[string]uint{"version": version}, err)
	}
	store, err := metadata.Open(dsn)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Ready(ctx); err != nil {
		return err
	}
	switch command {
	case "pool-configure":
		flags := flag.NewFlagSet(command, flag.ContinueOnError)
		copies := flags.Int("copies", 1, "minimum independently placed copies")
		reserve := flags.Int64("reserve", 0, "minimum spare bytes per node")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if flags.NArg() != 2 {
			return errors.New("usage: object-storage pool-configure [-copies N] [-reserve BYTES] NAME hot|cold")
		}
		return metadataResult(store.ConfigurePool(ctx, flags.Arg(0), flags.Arg(1), *copies, *reserve))
	case "pool-bind":
		if len(args) != 3 {
			return errors.New("usage: object-storage pool-bind POOL NODE SITE")
		}
		return metadataResult(store.BindPoolNode(ctx, args[0], args[1], args[2]))
	case "pool-nodes":
		if len(args) != 1 {
			return errors.New("usage: object-storage pool-nodes POOL")
		}
		return metadataResult(store.PoolNodes(ctx, args[0]))
	case "site-init":
		if len(args) != 2 {
			return errors.New("usage: object-storage site-init SITE_ID REGION")
		}
		return metadataResult(store.InitializeStorageSite(ctx, args[0], args[1]))
	case "tenant-create":
		if len(args) != 2 {
			return errors.New("usage: object-storage tenant-create TENANT QUOTA_BYTES")
		}
		quota, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			return errors.New("quota must be an integer byte count")
		}
		return metadataResult(store.CreateTenant(ctx, args[0], quota))
	case "credential-create":
		flags := flag.NewFlagSet(command, flag.ContinueOnError)
		bucket := flags.String("bucket", "", "scope the credential to this bucket")
		ttl := flags.Duration("ttl", 24*time.Hour, "credential lifetime")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if flags.NArg() != 3 {
			return errors.New("usage: object-storage credential-create [options] TENANT ROLE LABEL")
		}
		return metadataResult(store.IssueCredential(ctx, flags.Arg(0), *bucket, flags.Arg(2), metadata.Permission(flags.Arg(1)), *ttl))
	case "credential-revoke":
		if len(args) != 2 {
			return errors.New("usage: object-storage credential-revoke TENANT CREDENTIAL_ID")
		}
		id, err := strconv.ParseUint(args[1], 10, 64)
		if err != nil || id == 0 {
			return errors.New("credential ID must be a positive integer")
		}
		return metadataResult(map[string]uint64{"revoked": id}, store.RevokeCredential(ctx, args[0], id))
	case "node-register":
		flags := flag.NewFlagSet(command, flag.ContinueOnError)
		zone := flags.String("zone", "", "storage node failure zone")
		capacity := flags.Int64("capacity", 0, "node capacity in bytes")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if flags.NArg() != 2 || *zone == "" || *capacity < 1 {
			return errors.New("usage: object-storage node-register -zone ZONE -capacity BYTES NAME ENDPOINT")
		}
		return metadataResult(store.RegisterNode(ctx, flags.Arg(0), *zone, flags.Arg(1), *capacity))
	case "node-drain-request":
		if len(args) != 2 {
			return errors.New("usage: object-storage node-drain-request NODE_NAME REASON")
		}
		return metadataResult(store.RequestDrain(ctx, args[0], args[1]))
	case "node-drain", "node-drain-approve", "node-drain-status":
		if len(args) != 1 {
			return fmt.Errorf("usage: object-storage %s NODE_NAME", command)
		}
		if command != "node-drain-status" {
			return metadataResult(store.StartDrain(ctx, args[0]))
		}
		return metadataResult(store.DrainStatus(ctx, args[0]))
	case "expire-uploads":
		flags := flag.NewFlagSet(command, flag.ContinueOnError)
		limit := flags.Int("limit", 100, "maximum sessions to expire")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if flags.NArg() != 0 || *limit < 1 || *limit > 1000 {
			return errors.New("usage: object-storage expire-uploads [-limit 1..1000]")
		}
		var count int
		for count < *limit {
			settled, err := store.ExpireUpload(ctx)
			if err != nil {
				return err
			}
			if !settled {
				break
			}
			count++
		}
		return metadataResult(map[string]int{"expired": count}, nil)
	}
	principal, err := store.Authenticate(ctx, os.Getenv("OBJECT_STORAGE_ACCESS_TOKEN"))
	if err != nil {
		return err
	}
	if command == "bucket-create" {
		return createBucket(ctx, store, principal, args)
	}
	if command == "usage" {
		if len(args) != 0 {
			return errors.New("usage: object-storage usage")
		}
		return metadataResult(store.Usage(ctx, principal))
	}
	if command != "bucket-list" {
		return fmt.Errorf("unknown metadata command %q", command)
	}
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	after := flags.String("after", "", "list after this bucket name")
	limit := flags.Int("limit", 100, "maximum buckets to list")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("usage: object-storage bucket-list [options]")
	}
	return metadataResult(store.ListBuckets(ctx, principal, *after, *limit))
}

func createBucket(ctx context.Context, store *metadata.Store, principal metadata.Principal, args []string) error {
	flags := flag.NewFlagSet("bucket-create", flag.ContinueOnError)
	replicas := flags.Uint("replicas", 2, "desired replica count")
	quorum := flags.Uint("quorum", 2, "minimum verified replicas")
	uploadTTL := flags.Uint("upload-ttl", 86400, "upload session lifetime in seconds")
	retention := flags.Uint("retention", 0, "historical version retention in seconds, zero keeps versions")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 1 || *replicas > 9 || *quorum > 9 || *uploadTTL > math.MaxUint32 || *retention > math.MaxUint32 {
		return errors.New("usage: object-storage bucket-create [options] BUCKET")
	}
	policy := metadata.BucketPolicy{Replicas: uint8(*replicas), WriteQuorum: uint8(*quorum), UploadTTL: uint32(*uploadTTL)}
	if *retention != 0 {
		value := uint32(*retention)
		policy.VersionRetention = &value
	}
	return metadataResult(store.CreateBucket(ctx, principal, flags.Arg(0), policy))
}

func metadataResult(value any, err error) error {
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(value)
}
