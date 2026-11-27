package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"time"

	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/metadata"
)

func runReplication(ctx context.Context, args []string, logger *slog.Logger) error {
	flags := flag.NewFlagSet("replicate", flag.ContinueOnError)
	peer := flags.String("peer-origin", "", "verified standby gateway origin")
	bucket := flags.String("bucket", "", "local primary bucket")
	spool := flags.String("spool", "", "private source staging directory")
	interval := flags.Duration("interval", time.Second, "idle interval between replication passes")
	batch := flags.Int("batch", 64, "versions to copy per pass")
	sequence := flags.Uint64("sequence", 0, "retry one specific sequence (requires -once)")
	once := flags.Bool("once", false, "copy one batch and exit")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return err
	}
	if *peer == "" || *bucket == "" || *spool == "" || *interval < 100*time.Millisecond || *interval > time.Hour ||
		*batch < 1 || *batch > 1000 || (*sequence != 0 && !*once) || flags.NArg() != 0 {
		return errors.New("replicate requires -peer-origin, -bucket and -spool, with -batch between 1 and 1000")
	}
	store, err := metadata.Open(os.Getenv("OBJECT_STORAGE_MYSQL_DSN"))
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Ready(ctx); err != nil {
		return err
	}
	controller, err := cluster.New(store, os.Getenv("OBJECT_STORAGE_CLUSTER_KEY"), *spool, 1)
	if err != nil {
		return err
	}
	sender, err := cluster.NewReplicationSender(controller, *peer)
	if err != nil {
		return err
	}
	defer sender.Close()
	for ctx.Err() == nil {
		principal, err := store.Authenticate(ctx, os.Getenv("OBJECT_STORAGE_ACCESS_TOKEN"))
		if err != nil {
			return err
		}
		if *sequence != 0 {
			return metadataResult(sender.Retry(ctx, principal, *bucket, *sequence))
		}
		rule, err := sender.Copy(ctx, principal, *bucket, *batch)
		if *once {
			return metadataResult(rule, err)
		}
		if err != nil {
			logger.Warn("replication pass did not advance", "bucket", *bucket, "acknowledged", rule.Acknowledged, "error", err)
		} else if rule.Acknowledged < rule.LocalSequence {
			continue
		}
		timer := time.NewTimer(*interval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	return nil
}
