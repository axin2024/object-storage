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

func runTierWorker(ctx context.Context, args []string, logger *slog.Logger) error {
	flags := flag.NewFlagSet("tier-worker", flag.ContinueOnError)
	spool := flags.String("spool", "", "private per-worker staging directory")
	cold := flags.String("cold-volume", "", "site-private durable cold filesystem")
	restore := flags.String("restore-volume", "", "site-private temporary hot filesystem")
	interval := flags.Duration("interval", 5*time.Second, "idle interval between batches")
	lease := flags.Duration("lease", 10*time.Minute, "maximum attempt duration")
	once := flags.Bool("once", false, "run a single batch")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return err
	}
	if *spool == "" || *cold == "" || *restore == "" || *interval < time.Second || *interval > time.Hour || *lease < 3*time.Second || *lease > time.Hour || flags.NArg() != 0 {
		return errors.New("tier-worker requires -spool, -cold-volume and -restore-volume")
	}
	store, err := metadata.Open(os.Getenv("OBJECT_STORAGE_MYSQL_DSN"))
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Ready(ctx); err != nil {
		return err
	}
	controller, err := cluster.New(store, os.Getenv("OBJECT_STORAGE_CLUSTER_KEY"), *spool, 4)
	if err != nil {
		return err
	}
	closeTiers, err := controller.OpenTiers(*cold, *restore)
	if err != nil {
		return err
	}
	defer closeTiers()
	var nextCollection time.Time
	for ctx.Err() == nil {
		err := store.TierSchedule(ctx)
		for i := 0; i < 16 && ctx.Err() == nil; i++ {
			processed, jobErr := controller.ProcessTierJob(ctx, *lease)
			err = errors.Join(err, jobErr)
			if !processed {
				break
			}
		}
		if time.Now().After(nextCollection) {
			err = errors.Join(err, controller.CollectTierFiles(ctx))
			nextCollection = time.Now().Add(time.Minute)
		}
		if *once {
			return err
		}
		if err != nil && ctx.Err() == nil {
			logger.Error("tier worker batch failed", "error", err)
		}
		timer := time.NewTimer(*interval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}
	return nil
}
