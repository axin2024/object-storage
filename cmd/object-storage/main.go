package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/axin2024/object-storage/internal/cluster"
	"github.com/axin2024/object-storage/internal/gateway"
	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

var version = "development"
var revision = "unpublished"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], logger); err != nil {
		logger.Error("object-storage stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, logger *slog.Logger) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprintln(os.Stderr, "Usage: object-storage <version|gateway|node|maintenance|tier-worker|replicate|put|get|list|verify|node-token|node-register|pool-configure|pool-bind|pool-nodes|node-drain-request|node-drain-approve|node-drain-status|migrate|site-init|tenant-create|credential-create|credential-revoke|bucket-create|bucket-list|usage|expire-uploads> [options]")
		return nil
	}
	switch args[0] {
	case "version":
		if len(args) != 1 {
			return errors.New("usage: object-storage version")
		}
		return metadataResult(map[string]any{"version": version, "commit": revision, "go": runtime.Version(), "schema": metadata.SchemaVersion}, nil)
	case "node":
		return runNode(ctx, args[1:], logger)
	case "gateway":
		return runGateway(ctx, args[1:], logger)
	case "maintenance":
		return runMaintenance(ctx, args[1:], logger.With("service", "maintenance"))
	case "tier-worker":
		return runTierWorker(ctx, args[1:], logger.With("service", "tier-worker"))
	case "replicate":
		return runReplication(ctx, args[1:], logger.With("service", "replication"))
	case "put", "get", "list":
		return runClient(ctx, args[0], args[1:])
	case "verify":
		return verifyFile(args[1:])
	case "node-token":
		if len(args) != 2 {
			return errors.New("usage: object-storage node-token NODE_NAME")
		}
		token, err := cluster.NodeToken(os.Getenv("OBJECT_STORAGE_CLUSTER_KEY"), args[1])
		if err != nil {
			return err
		}
		fmt.Fprintln(os.Stdout, token)
		return nil
	case "migrate", "site-init", "tenant-create", "credential-create", "credential-revoke", "bucket-create", "bucket-list", "usage",
		"node-register", "pool-configure", "pool-bind", "pool-nodes", "node-drain-request", "node-drain", "node-drain-approve", "node-drain-status", "expire-uploads":
		return runMetadata(ctx, args[0], args[1:])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func runNode(ctx context.Context, args []string, logger *slog.Logger) error {
	flags := flag.NewFlagSet("node", flag.ContinueOnError)
	address := flags.String("listen", "127.0.0.1:8091", "node listen address")
	directory := flags.String("data", "", "node data directory")
	tlsCert := flags.String("tls-cert", "", "PEM certificate for a non-loopback listener")
	tlsKey := flags.String("tls-key", "", "PEM key for a non-loopback listener")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return err
	}
	if *directory == "" || flags.NArg() != 0 {
		return errors.New("node requires -data and accepts no positional arguments")
	}
	store, err := node.Open(*directory)
	if err != nil {
		return err
	}
	defer store.Close()
	handler, err := node.Handler(store, os.Getenv("OBJECT_STORAGE_NODE_TOKEN"), logger)
	if err != nil {
		return err
	}
	return serveHTTP(ctx, *address, *tlsCert, *tlsKey, 2*time.Minute, handler, logger.With("service", "node"))
}

func runGateway(ctx context.Context, args []string, logger *slog.Logger) error {
	flags := flag.NewFlagSet("gateway", flag.ContinueOnError)
	address := flags.String("listen", "127.0.0.1:8080", "gateway listen address")
	spool := flags.String("spool", "", "private gateway staging directory")
	cold := flags.String("cold-volume", "", "site-private durable cold filesystem")
	restore := flags.String("restore-volume", "", "site-private temporary hot filesystem")
	peer := flags.String("peer-origin", "", "verified standby origin for manual replication retries")
	slots := flags.Int("spool-slots", 32, "maximum concurrently staged blocks")
	timeout := flags.Duration("request-timeout", 5*time.Minute, "whole request timeout, including object transfer")
	tlsCert := flags.String("tls-cert", "", "PEM certificate for a non-loopback listener")
	tlsKey := flags.String("tls-key", "", "PEM key for a non-loopback listener")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return err
	}
	if *spool == "" || *timeout < 5*time.Second || *timeout > 24*time.Hour || flags.NArg() != 0 {
		return errors.New("gateway requires -spool and accepts no positional arguments")
	}
	store, err := metadata.Open(os.Getenv("OBJECT_STORAGE_MYSQL_DSN"))
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Ready(ctx); err != nil {
		return err
	}
	controller, err := cluster.New(store, os.Getenv("OBJECT_STORAGE_CLUSTER_KEY"), *spool, *slots)
	if err != nil {
		return err
	}
	closeTiers, err := controller.OpenTiers(*cold, *restore)
	if err != nil {
		return err
	}
	defer closeTiers()
	var sender *cluster.ReplicationSender
	if *peer != "" {
		sender, err = cluster.NewReplicationSender(controller, *peer)
		if err != nil {
			return err
		}
		defer sender.Close()
	}
	return serveHTTP(ctx, *address, *tlsCert, *tlsKey, *timeout, gateway.HandlerWithReplication(store, controller, logger, sender), logger.With("service", "gateway"))
}

func serveHTTP(ctx context.Context, address, tlsCert, tlsKey string, timeout time.Duration, handler http.Handler, logger *slog.Logger) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid listen address: %w", err)
	}
	if (tlsCert == "") != (tlsKey == "") {
		return errors.New("both TLS certificate and key are required")
	}
	if tlsCert == "" && !net.ParseIP(host).IsLoopback() {
		return errors.New("TLS is required for a non-loopback address")
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       timeout,
		WriteTimeout:      timeout,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    32 << 10,
	}
	done := make(chan error, 1)
	go func() {
		if tlsCert != "" {
			done <- server.ServeTLS(listener, tlsCert, tlsKey)
		} else {
			done <- server.Serve(listener)
		}
	}()
	defer listener.Close()
	logger.Info("listening", "address", listener.Addr().String(), "tls", tlsCert != "")
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(err, server.Close())
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
