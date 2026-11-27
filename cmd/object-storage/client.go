package main

import (
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/axin2024/object-storage/internal/client"
)

func runClient(ctx context.Context, command string, args []string) error {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	address := os.Getenv("OBJECT_STORAGE_GATEWAY_URL")
	if address == "" {
		address = "http://127.0.0.1:8080"
	}
	flags.StringVar(&address, "gateway", address, "gateway URL")
	switch command {
	case "put":
		session := flags.String("upload-id", "", "resume this upload session")
		epoch := flags.Uint64("write-epoch", 0, "required for a new upload to a replicated bucket")
		partSize := flags.Int64("part-size", 0, "chunk size in bytes, zero uses the automatic layout")
		expected := flags.String("if-version", "", "current version ID, zero requires an absent object")
		if err := flags.Parse(args); err != nil {
			return flagError(err)
		}
		if flags.NArg() != 3 || *partSize < 0 {
			return errors.New("usage: object-storage put [options] BUCKET KEY FILE")
		}
		options := client.UploadOptions{Session: *session, PartSize: *partSize, WriteEpoch: *epoch, OnSession: func(id string) {
			fmt.Fprintf(os.Stderr, "Upload session %s\n", id)
		}}
		if *expected != "" {
			version, err := strconv.ParseUint(*expected, 10, 64)
			if err != nil {
				return err
			}
			options.ExpectedVersion = &version
		}
		file, err := os.Open(flags.Arg(2))
		if err != nil {
			return err
		}
		defer file.Close()
		info, err := file.Stat()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errors.New("upload input must be a regular file")
		}
		api, err := client.New(address, os.Getenv("OBJECT_STORAGE_ACCESS_TOKEN"))
		if err != nil {
			return err
		}
		return metadataResult(api.Upload(ctx, flags.Arg(0), flags.Arg(1), file, info.Size(), options))
	case "get":
		version := flags.Uint64("version", 0, "read this historical version")
		if err := flags.Parse(args); err != nil {
			return flagError(err)
		}
		if flags.NArg() != 3 {
			return errors.New("usage: object-storage get [options] BUCKET KEY OUTPUT")
		}
		api, err := client.New(address, os.Getenv("OBJECT_STORAGE_ACCESS_TOKEN"))
		if err != nil {
			return err
		}
		return saveDownload(ctx, api, flags.Arg(0), flags.Arg(1), *version, flags.Arg(2))
	case "list":
		prefix := flags.String("prefix", "", "include object keys with this prefix")
		cursor := flags.String("cursor", "", "continue a previous listing")
		history := flags.Bool("versions", false, "include prior versions and deletion markers")
		if err := flags.Parse(args); err != nil {
			return flagError(err)
		}
		if flags.NArg() != 1 {
			return errors.New("usage: object-storage list [options] BUCKET")
		}
		api, err := client.New(address, os.Getenv("OBJECT_STORAGE_ACCESS_TOKEN"))
		if err != nil {
			return err
		}
		return metadataResult(api.List(ctx, flags.Arg(0), *prefix, *cursor, *history))
	default:
		return fmt.Errorf("unknown client command %q", command)
	}
}

func flagError(err error) error {
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return err
}

func saveDownload(ctx context.Context, api *client.Client, bucket, key string, version uint64, output string) error {
	tmp, err := os.CreateTemp(filepath.Dir(output), ".object-storage-download-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	digest, bytes, fetchErr := api.Download(ctx, bucket, key, version, tmp)
	if fetchErr != nil {
		return errors.Join(fetchErr, tmp.Close())
	}
	if err := errors.Join(tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	// The temporary file is on the same volume. A hard link publishes verified
	// bytes atomically and fails if the destination already exists.
	if err := os.Link(tmp.Name(), output); err != nil {
		return fmt.Errorf("publish output on a filesystem supporting hard links and choose an unused name: %w", err)
	}
	return metadataResult(map[string]any{"file": output, "bytes": bytes, "sha256": digest}, nil)
}

func verifyFile(args []string) error {
	if len(args) != 2 || len(args[1]) != 64 {
		return errors.New("usage: object-storage verify FILE EXPECTED_SHA256")
	}
	if _, err := hex.DecodeString(args[1]); err != nil {
		return errors.New("expected SHA-256 must contain 64 hexadecimal characters")
	}
	file, err := os.Open(args[0])
	if err != nil {
		return err
	}
	defer file.Close()
	digest, err := client.Digest(file)
	if err != nil {
		return err
	}
	if !strings.EqualFold(digest, args[1]) {
		return fmt.Errorf("checksum mismatch, computed SHA-256 %s", digest)
	}
	return metadataResult(map[string]string{"file": args[0], "sha256": digest}, nil)
}
