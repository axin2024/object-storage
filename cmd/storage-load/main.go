package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/axin2024/object-storage/internal/client"
	"github.com/axin2024/object-storage/internal/metadata"
)

type settings struct {
	url, bucket, runID string
	concurrency        int
	objectBytes        int64
	limit              time.Duration
}

type transferResult struct {
	Phase     string `json:"phase"`
	Operation string `json:"operation"`
	Key       string `json:"key"`
	Version   uint64 `json:"version"`
	Bytes     int64  `json:"bytes"`
	Millis    int64  `json:"milliseconds"`
	SHA256    string `json:"sha256,omitempty"`
	Error     string `json:"error,omitempty"`
}

type phaseResult struct {
	Name       string           `json:"name"`
	Transfers  int              `json:"transfers"`
	Reads      int              `json:"reads"`
	Writes     int              `json:"writes"`
	Errors     int              `json:"errors"`
	Bytes      int64            `json:"bytes"`
	WallMillis int64            `json:"wall_milliseconds"`
	P95Millis  int64            `json:"p95_milliseconds"`
	Results    []transferResult `json:"results"`
}

func main() {
	var options settings
	flag.StringVar(&options.url, "gateway", "http://127.0.0.1:8080", "gateway origin")
	flag.StringVar(&options.bucket, "bucket", "load-fixture", "validated existing bucket in an isolated tenant")
	flag.StringVar(&options.runID, "run", "", "unique prefix for this synthetic run")
	flag.IntVar(&options.concurrency, "concurrency", 64, "even worker count between 2 and 128")
	flag.Int64Var(&options.objectBytes, "object-bytes", 16<<20, "size of each synthetic object")
	flag.DurationVar(&options.limit, "timeout", 15*time.Minute, "overall run deadline")
	flag.Parse()
	if options.runID == "" || flag.NArg() != 0 || options.concurrency < 2 || options.concurrency > 128 || options.concurrency%2 != 0 ||
		options.objectBytes < 1 || options.objectBytes > 128<<20 || options.limit < time.Second {
		fmt.Fprintln(os.Stderr, "Set a unique -run prefix and valid workload settings. The bucket must already exist.")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, options.limit)
	defer cancel()
	if err := perform(ctx, options); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type sample struct {
	key     string
	data    *syntheticObject
	digest  string
	version uint64
}

func perform(ctx context.Context, options settings) error {
	api, err := client.New(options.url, os.Getenv("OBJECT_STORAGE_ACCESS_TOKEN"))
	if err != nil {
		return err
	}
	inputs := make([]sample, options.concurrency)
	half := len(inputs) / 2
	for i := range inputs {
		key := "load/" + options.runID + "/" + strconv.Itoa(i)
		content := newSample(i, options.objectBytes)
		digest, err := client.Digest(io.NewSectionReader(content, 0, content.length))
		if err != nil {
			return err
		}
		inputs[i] = sample{key: key, data: content, digest: digest}
	}
	started := time.Now().UTC()
	upload := func(input *sample) error {
		absent := uint64(0)
		result, err := api.Upload(ctx, options.bucket, input.key, input.data, input.data.length,
			client.UploadOptions{PartSize: input.data.length, ExpectedVersion: &absent})
		input.version = result.ID
		if err != nil {
			return err
		}
		return verifyReceipt(result, input.digest, input.data.length)
	}
	download := func(input *sample) error {
		digest, length, err := api.Download(ctx, options.bucket, input.key, input.version, io.Discard)
		if err != nil {
			return err
		}
		if digest != input.digest || length != input.data.length {
			return errors.New("download differs from independent synthetic fixture")
		}
		return nil
	}
	warmup := runPhase("warmup", inputs[:half], func(i int) bool { return true }, upload, download)
	phases := []phaseResult{warmup}
	if warmup.Errors == 0 {
		phases = append(phases, runPhase("mixed", inputs, func(i int) bool { return i >= half }, upload, download))
		if phases[1].Errors == 0 {
			phases = append(phases, runPhase("verify", inputs, func(i int) bool { return false }, upload, download))
		}
	}
	result := struct {
		Run         string        `json:"run"`
		Started     time.Time     `json:"started_utc"`
		Finished    time.Time     `json:"finished_utc"`
		Concurrency int           `json:"concurrency"`
		ObjectBytes int64         `json:"object_bytes"`
		Phases      []phaseResult `json:"phases"`
	}{
		Run: options.runID, Started: started, Finished: time.Now().UTC(),
		Concurrency: options.concurrency, ObjectBytes: options.objectBytes, Phases: phases,
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		return err
	}
	if len(phases) != 3 || phases[2].Errors != 0 {
		return errors.New("one or more transfers failed; inspect the JSON evidence")
	}
	return nil
}

func runPhase(name string, inputs []sample, isWrite func(int) bool, upload, download func(*sample) error) phaseResult {
	var group sync.WaitGroup
	start := make(chan struct{})
	ready := sync.WaitGroup{}
	ready.Add(len(inputs))
	results := make([]transferResult, len(inputs))
	for i := range inputs {
		group.Go(func() {
			ready.Done()
			<-start
			began := time.Now()
			input := &inputs[i]
			row := transferResult{Phase: name, Operation: "read", Key: input.key, Bytes: input.data.length}
			operation := download
			if isWrite(i) {
				operation = upload
				row.Operation = "write"
			}
			err := operation(input)
			row.Version, row.Millis = input.version, time.Since(began).Milliseconds()
			if err != nil {
				row.Error = err.Error()
			} else {
				row.SHA256 = input.digest
			}
			results[i] = row
		})
	}
	ready.Wait()
	began := time.Now()
	close(start)
	group.Wait()
	phase := phaseResult{Name: name, Transfers: len(results), WallMillis: time.Since(began).Milliseconds(), Results: results}
	latencies := make([]int64, 0, len(results))
	for _, row := range results {
		if row.Operation == "write" {
			phase.Writes++
		} else {
			phase.Reads++
		}
		if row.Error != "" {
			phase.Errors++
		} else {
			phase.Bytes += row.Bytes
			latencies = append(latencies, row.Millis)
		}
	}
	if len(latencies) > 0 {
		slices.Sort(latencies)
		phase.P95Millis = latencies[(95*len(latencies)+99)/100-1]
	}
	return phase
}

func verifyReceipt(version metadata.Version, digest string, length int64) error {
	if version.ID == 0 || version.SHA256 == nil || *version.SHA256 != digest || version.Bytes != length {
		return errors.New("published receipt differs from independent synthetic fixture")
	}
	return nil
}

type syntheticObject struct {
	tile   [64 << 10]byte
	length int64
}

func newSample(index int, length int64) *syntheticObject {
	seed := sha256.Sum256([]byte("object-storage fixed load sample " + strconv.Itoa(index)))
	source := &syntheticObject{length: length}
	rand.NewChaCha8(seed).Read(source.tile[:])
	return source
}

func (source *syntheticObject) ReadAt(target []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, errors.New("negative sample offset")
	}
	if offset >= source.length {
		return 0, io.EOF
	}
	n := int(min(int64(len(target)), source.length-offset))
	for written := 0; written < n; {
		position := offset + int64(written)
		tile, relative := position/int64(len(source.tile)), int(position%int64(len(source.tile)))
		if relative < 8 {
			var index [8]byte
			binary.LittleEndian.PutUint64(index[:], uint64(tile)^binary.LittleEndian.Uint64(source.tile[:8]))
			written += copy(target[written:n], index[relative:])
		} else {
			written += copy(target[written:n], source.tile[relative:])
		}
	}
	if n != len(target) {
		return n, io.EOF
	}
	return n, nil
}

var _ io.ReaderAt = (*syntheticObject)(nil)
