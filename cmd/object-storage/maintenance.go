package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/metadata"
)

func runMaintenance(ctx context.Context, args []string, logger *slog.Logger) error {
	flags := flag.NewFlagSet("maintenance", flag.ContinueOnError)
	spool := flags.String("spool", "", "private repair staging directory")
	interval := flags.Duration("interval", 5*time.Second, "time between batches")
	grace := flags.Duration("collect-grace", metadata.MinimumCollectionGrace, "minimum unreferenced block age")
	limit := flags.Int("batch", 16, "maximum iterations per batch")
	once := flags.Bool("once", false, "run one batch and print a JSON summary")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return err
	}
	if *spool == "" || *limit < 1 || *limit > 1000 || *grace < metadata.MinimumCollectionGrace || *interval < time.Second || flags.NArg() != 0 {
		return errors.New("usage: object-storage maintenance -spool DIRECTORY [-batch N] [-interval DURATION] [-collect-grace DURATION] [-once]")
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
	for ctx.Err() == nil {
		report, err := maintenanceBatch(ctx, store, controller, *grace, *limit, logger)
		if *once {
			if printErr := metadataResult(report, nil); printErr != nil {
				return errors.Join(err, printErr)
			}
			return err
		}
		if err != nil && ctx.Err() == nil {
			logger.Error("maintenance batch encountered failures", "error", err)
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

type maintenanceReport struct {
	ExpiredUploads int `json:"expired_uploads"`
	PrunedVersions int `json:"pruned_versions"`
	CheckedBlocks  int `json:"checked_blocks"`
	DataAtRisk     int `json:"data_at_risk"`
	Collections    int `json:"collection_attempts"`
	DrainSteps     int `json:"drain_steps"`
}

func maintenanceBatch(ctx context.Context, store *metadata.Store, controller *cluster.Controller, grace time.Duration, limit int, logger *slog.Logger) (maintenanceReport, error) {
	var failures error
	report := maintenanceReport{}
	for range limit {
		if ctx.Err() != nil {
			break
		}
		expired, err := store.ExpireUpload(ctx)
		failures = errors.Join(failures, maintenanceError("expire upload", err))
		pruned, err := store.PruneVersion(ctx)
		failures = errors.Join(failures, maintenanceError("prune version", err))
		check, checked, err := controller.CheckNext(ctx)
		failures = errors.Join(failures, maintenanceError("check block", err))
		collected, err := controller.CollectNext(ctx, grace)
		failures = errors.Join(failures, maintenanceError("collect block generation", err))
		drain, drained, err := controller.DrainNext(ctx)
		failures = errors.Join(failures, maintenanceError("drain node", err))

		if expired {
			report.ExpiredUploads++
		}
		if pruned {
			report.PrunedVersions++
		}
		if checked && check.State != "" {
			report.CheckedBlocks++
			if check.State != "healthy" {
				report.DataAtRisk++
				logger.Warn("block check found fewer verified replicas than required", "check", check)
			}
		}
		if collected {
			report.Collections++
		}
		if drained && drain.State != "" {
			report.DrainSteps++
			if drain.State == "retired" {
				logger.Info("storage node retired", "node", drain.NodeName, "id", drain.NodeID)
			}
		}
		if !expired && !pruned && !checked && !collected && !drained {
			break
		}
	}
	return report, failures
}

func maintenanceError(operation string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", operation, err)
}
