package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/spf13/cobra"

	"github.com/art22m/dclone/internal/checkpoint"
	"github.com/art22m/dclone/internal/copier"
	"github.com/art22m/dclone/internal/progress"
	"github.com/art22m/dclone/internal/retry"
)

// backupFlags holds the raw flag values bound by Cobra.
type backupFlags struct {
	srcProfile string
	dstProfile string
	dstBucket  string

	chunksDir string
	srcBucket string
	chunkFrom int
	chunkTo   int // -1 means "all"

	workers         int
	partSizeMB      int
	partConcurrency int
	maxRetries      int
	objectTimeout   time.Duration
}

func newBackupCmd() *cobra.Command {
	f := &backupFlags{}

	cmd := &cobra.Command{
		Use:   "backup",
		Short: "Copy objects listed in chunk files from source S3 to destination S3",
		Long: `backup reads chunk files (one S3 key per line) produced by S3 Inventory and
copies each object from the source bucket to the destination bucket.

Credentials and endpoint are read from ~/.aws/config for each named profile:

  [profile source]
  aws_access_key_id     = <key>
  aws_secret_access_key = <secret>
  region                = us-east-1
  endpoint_url          = https://s3.source-provider.com

  [profile destination]
  aws_access_key_id     = <key>
  aws_secret_access_key = <secret>
  region                = us-east-1
  endpoint_url          = https://s3.destination-provider.com

Chunk directory layout:
  <chunks-dir>/<src-bucket>/chunk_0000.txt
  <chunks-dir>/<src-bucket>/chunk_0001.txt
  ...

Objects are written to <dst-bucket>/<src-bucket>/<key>.
A chunk is marked done by creating <chunk>.done next to it.
`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runBackup(cmd.Context(), f)
		},
	}

	cmd.Flags().StringVar(&f.srcProfile, "src-profile", "", "AWS profile name for source S3 (required)")
	cmd.Flags().StringVar(&f.dstProfile, "dst-profile", "", "AWS profile name for destination S3 (required)")
	cmd.Flags().StringVar(&f.dstBucket, "dst-bucket", "", "Destination bucket name (required)")
	cmd.Flags().StringVar(&f.chunksDir, "chunks-dir", "./chunks", "Path to the chunks root directory")
	cmd.Flags().StringVar(&f.srcBucket, "src-bucket", "", "Source bucket name to process (required)")
	cmd.Flags().IntVar(&f.chunkFrom, "chunk-from", 0, "First chunk number to process (inclusive)")
	cmd.Flags().IntVar(&f.chunkTo, "chunk-to", -1, "Last chunk number to process (inclusive); -1 means all")
	cmd.Flags().IntVar(&f.workers, "workers", 32, "Number of concurrent copy workers")
	cmd.Flags().IntVar(&f.partSizeMB, "part-size", 64, "Part size in MiB (also the multipart threshold: objects larger than this are multipart-uploaded)")
	cmd.Flags().IntVar(&f.partConcurrency, "part-concurrency", 4, "Concurrent parts per multipart upload")
	cmd.Flags().IntVar(&f.maxRetries, "max-retries", 7, "Maximum retry attempts for transient errors")
	cmd.Flags().DurationVar(&f.objectTimeout, "object-timeout", 0, "Per-object timeout covering HEAD+GET+Upload across all retries (0 = no timeout; set based on max_object_size/bandwidth, e.g. 2h for 50GB at 70MB/s)")

	_ = cmd.MarkFlagRequired("src-profile")
	_ = cmd.MarkFlagRequired("dst-profile")
	_ = cmd.MarkFlagRequired("dst-bucket")
	_ = cmd.MarkFlagRequired("src-bucket")

	return cmd
}

// chunkFile represents one chunk file to process.
type chunkFile struct {
	path  string // absolute path to chunk_XXXX.txt
	index int    // numeric suffix from filename
}

// runBackup is the main entry point after flag parsing.
func runBackup(ctx context.Context, f *backupFlags) error {
	// Graceful shutdown on SIGINT/SIGTERM
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case sig := <-sigCh:
			log.Printf("received %s, shutting down gracefully…", sig)
			cancel()
		case <-ctx.Done():
		}
	}()

	// Build S3 clients
	srcClient, err := newS3Client(ctx, f.srcProfile)
	if err != nil {
		return fmt.Errorf("source S3 client: %w", err)
	}
	dstClient, err := newS3Client(ctx, f.dstProfile)
	if err != nil {
		return fmt.Errorf("destination S3 client: %w", err)
	}

	// Collect chunk files for this bucket in the requested range
	chunks, err := collectChunks(f.chunksDir, f.srcBucket, f.chunkFrom, f.chunkTo)
	if err != nil {
		return fmt.Errorf("collecting chunks: %w", err)
	}
	if len(chunks) == 0 {
		return fmt.Errorf("no chunk files found in %s/%s (range %d..%d)",
			f.chunksDir, f.srcBucket, f.chunkFrom, f.chunkTo)
	}

	// Split chunks into already-done and pending
	var pending []chunkFile
	var alreadyDoneCount int64
	for _, c := range chunks {
		if checkpoint.IsDone(c.path) {
			n, err := countLines(c.path)
			if err != nil {
				log.Printf("warn: cannot count lines in done chunk %s: %v", c.path, err)
			}
			alreadyDoneCount += n
		} else {
			pending = append(pending, c)
		}
	}

	// Count total objects in pending chunks
	var total int64
	for _, c := range pending {
		n, err := countLines(c.path)
		if err != nil {
			return fmt.Errorf("counting lines in %s: %w", c.path, err)
		}
		total += n
	}

	log.Printf("bucket=%s  chunks total=%d  already-done=%d  pending=%d  objects=%d  workers=%d",
		f.srcBucket, len(chunks), len(chunks)-len(pending), len(pending), total, f.workers)

	// Progress
	reporter, stats := progress.New(total, alreadyDoneCount)
	progressDone := make(chan struct{})
	go func() {
		reporter.Run(progressDone)
	}()

	// Build copier
	cp := copier.New(copier.Config{
		Src:           srcClient,
		Upload:        copier.NewUploader(dstClient, int64(f.partSizeMB)<<20, f.partConcurrency),
		SrcBucket:     f.srcBucket,
		DstBucket:     f.dstBucket,
		DstPrefix:     f.srcBucket,
		ObjectTimeout: f.objectTimeout,
		Retrier: &retry.Retrier{
			MaxAttempts: f.maxRetries,
			BaseDelay:   1 * time.Second,
			MaxDelay:    30 * time.Second,
			Multiplier:  2.0,
		},
	})

	// Worker pool: one shared job channel for all chunks
	type job struct {
		key       string
		done      func()
		reportErr func(key string)
		logErr    func(key string, err error)
	}
	jobs := make(chan job, f.workers*4)

	var workerWg sync.WaitGroup
	for range f.workers {
		workerWg.Add(1)
		go func() {
			defer workerWg.Done()
			for j := range jobs {
				if ctx.Err() != nil {
					// context cancelled — drain without counting as errors
					j.done()
					continue
				}
				res := cp.Copy(ctx, j.key, stats)
				if res.Status == copier.StatusSkipError {
					if res.Err != nil {
						j.logErr(res.Key, res.Err)
					}
					j.reportErr(res.Key)
				}
				j.done()
			}
		}()
	}

	// Feed work chunk by chunk; wait for each chunk before marking it done
	var runErr error
	for _, chunk := range pending {
		if ctx.Err() != nil {
			runErr = ctx.Err()
			break
		}

		var (
			mu      sync.Mutex
			errKeys []string
		)
		chunkLog := openChunkLog(chunk.path + ".log")

		reportErr := func(key string) {
			mu.Lock()
			errKeys = append(errKeys, key)
			mu.Unlock()
		}
		logErr := func(key string, err error) {
			if chunkLog == nil {
				return
			}
			line := fmt.Sprintf("%s ERR %s: %v\n", time.Now().Format("2006/01/02 15:04:05"), key, err)
			mu.Lock()
			chunkLog.WriteString(line) //nolint:errcheck
			mu.Unlock()
		}

		var chunkWg sync.WaitGroup
		if err := scanKeys(ctx, chunk.path, func(key string) {
			chunkWg.Add(1)
			jobs <- job{
				key:       key,
				done:      chunkWg.Done,
				reportErr: reportErr,
				logErr:    logErr,
			}
		}); err != nil && ctx.Err() == nil {
			log.Printf("ERROR reading chunk %s: %v — skipping", chunk.path, err)
		}
		chunkWg.Wait()
		if chunkLog != nil {
			chunkLog.Close()
		}

		// Write errors file if any keys failed
		if len(errKeys) > 0 {
			if werr := writeErrorsFile(chunk.path+".errors", errKeys); werr != nil {
				log.Printf("warn: could not write errors file for %s: %v", chunk.path, werr)
			}
		}

		// Mark chunk done only if context is still alive (no interrupted run)
		if ctx.Err() == nil {
			if err := checkpoint.MarkDone(chunk.path); err != nil {
				log.Printf("warn: could not mark chunk done %s: %v", chunk.path, err)
			}
		}
	}

	close(jobs)
	workerWg.Wait()

	close(progressDone)
	reporter.PrintSummary()

	if errors.Is(runErr, context.Canceled) {
		fmt.Fprintln(os.Stderr, "\nInterrupted. Re-run to resume from the last completed chunk.")
	}

	return runErr
}

// newS3Client creates an AWS SDK v2 S3 client from a named profile.
// The profile must contain endpoint_url and region (alongside credentials).
func newS3Client(ctx context.Context, profile string) (*s3.Client, error) {
	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithSharedConfigProfile(profile),
	)
	if err != nil {
		return nil, fmt.Errorf("load profile %q: %w", profile, err)
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		// Path-style addressing is required for non-AWS S3-compatible endpoints.
		o.UsePathStyle = true
		// Disable checksum validation that some S3-compatible stores don't support.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		// Disable SDK built-in retry: all retries are handled by our custom Retrier.
		o.Retryer = aws.NopRetryer{}
	})
	return client, nil
}

// collectChunks returns the sorted list of chunk files for the given bucket and range.
func collectChunks(chunksDir, bucket string, from, to int) ([]chunkFile, error) {
	dir := filepath.Join(chunksDir, bucket)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read dir %s: %w", dir, err)
	}

	var chunks []chunkFile
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, "chunk_") || !strings.HasSuffix(name, ".txt") {
			continue
		}
		// Parse the numeric index from chunk_XXXX.txt
		numStr := strings.TrimPrefix(name, "chunk_")
		numStr = strings.TrimSuffix(numStr, ".txt")
		idx, err := strconv.Atoi(numStr)
		if err != nil {
			continue
		}
		if idx < from {
			continue
		}
		if to >= 0 && idx > to {
			continue
		}
		chunks = append(chunks, chunkFile{
			path:  filepath.Join(dir, name),
			index: idx,
		})
	}

	sort.Slice(chunks, func(i, j int) bool {
		return chunks[i].index < chunks[j].index
	})
	return chunks, nil
}

// countLines counts non-empty lines in a file.
func countLines(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()

	var count int64
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 256*1024), 256*1024)
	for sc.Scan() {
		if sc.Text() != "" {
			count++
		}
	}
	return count, sc.Err()
}

// scanKeys calls fn for each non-empty line in path without loading the whole file into memory.
// It stops early and returns ctx.Err() if the context is cancelled.
func scanKeys(ctx context.Context, path string, fn func(string)) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 256*1024), 256*1024)
	for sc.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if line := sc.Text(); line != "" {
			fn(line)
		}
	}
	return sc.Err()
}

// writeErrorsFile writes failed keys to path, one per line, overwriting any previous content.
func writeErrorsFile(path string, keys []string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := bufio.NewWriter(f)
	for _, k := range keys {
		if _, err := fmt.Fprintln(w, k); err != nil {
			return err
		}
	}
	return w.Flush()
}

// openChunkLog opens (or creates) a per-chunk log file for writing error details.
// If the file cannot be opened, returns a no-op writer so callers need not check for nil.
func openChunkLog(path string) *os.File {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		log.Printf("warn: could not open chunk log %s: %v", path, err)
		return nil
	}
	return f
}
