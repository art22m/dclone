// Package copier implements HEAD→GET→Upload object transfer between S3-compatible stores.
// The upload uses manager.Uploader which transparently selects a single PutObject
// for small objects and multipart upload for large ones.
package copier

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/art22m/dclone/internal/progress"
	"github.com/art22m/dclone/internal/retry"
)

const (
	defaultPartSize        = 64 << 20 // 64 MiB
	defaultPartConcurrency = 4
)

// SrcS3 is the subset of the S3 API used for reading objects from the source bucket.
type SrcS3 interface {
	HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// Uploader abstracts the upload side so tests can inject a mock.
type Uploader interface {
	Upload(ctx context.Context, input *s3.PutObjectInput) (*manager.UploadOutput, error)
}

// uploaderAdapter wraps *manager.Uploader to satisfy Uploader.
type uploaderAdapter struct{ u *manager.Uploader }

func (a *uploaderAdapter) Upload(ctx context.Context, input *s3.PutObjectInput) (*manager.UploadOutput, error) {
	return a.u.Upload(ctx, input)
}

// NewUploader creates a production Uploader backed by manager.Uploader.
func NewUploader(dst *s3.Client, partSize int64, concurrency int) Uploader {
	if partSize <= 0 {
		partSize = defaultPartSize
	}
	if concurrency <= 0 {
		concurrency = defaultPartConcurrency
	}
	u := manager.NewUploader(dst, func(up *manager.Uploader) {
		up.PartSize = partSize
		up.Concurrency = concurrency
		up.LeavePartsOnError = false
	})
	return &uploaderAdapter{u: u}
}

// Config holds all parameters for a Copier instance.
type Config struct {
	Src       SrcS3
	Upload    Uploader
	SrcBucket string
	DstBucket string
	// DstPrefix is prepended to every destination key (no trailing slash).
	// Typically equals the source bucket name.
	DstPrefix string
	Retrier   *retry.Retrier
	// ObjectTimeout is the maximum duration for a single object copy (HEAD + GET + Upload).
	// Zero means no timeout.
	ObjectTimeout time.Duration
}

func (c *Config) applyDefaults() {
	if c.Retrier == nil {
		c.Retrier = retry.Default()
	}
}

// Status represents the outcome of a single Copy call.
type Status int

const (
	StatusSuccess   Status = iota
	StatusSkip404          // source object not found (404)
	StatusSkipError        // non-retryable or exhausted-retry error
)

// Result is returned by Copy for each object.
type Result struct {
	Key    string
	Status Status
	Bytes  int64
	Err    error
}

// Copier copies objects from a source S3 bucket to a destination S3 bucket.
type Copier struct {
	cfg Config
}

// New creates a new Copier.
func New(cfg Config) *Copier {
	cfg.applyDefaults()
	return &Copier{cfg: cfg}
}

// Copy copies the object identified by key from src to dst, recording the
// result atomically into stats.
func (c *Copier) Copy(ctx context.Context, key string, stats *progress.Stats) Result {
	if c.cfg.ObjectTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.ObjectTimeout)
		defer cancel()
	}

	// 1. HEAD — fetch size and metadata without transferring the body.
	head, err := c.headWithRetry(ctx, key)
	if err != nil {
		if retry.IsNotFound(err) {
			atomic.AddInt64(&stats.Skip404, 1)
			atomic.AddInt64(&stats.Processed, 1)
			return Result{Key: key, Status: StatusSkip404}
		}
		atomic.AddInt64(&stats.SkipErr, 1)
		atomic.AddInt64(&stats.Processed, 1)
		return Result{Key: key, Status: StatusSkipError,
			Err: fmt.Errorf("HEAD %s: %w", key, err)}
	}

	size := aws.ToInt64(head.ContentLength)
	dst := c.dstKey(key)

	// 2. GET source body and stream into the uploader.
	// The whole GET+Upload pair is retried together so the body stream is
	// always fresh at the start of each attempt. Trade-off: each retry
	// re-downloads the full object body from scratch (no resume).
	err = c.cfg.Retrier.Do(ctx, func() error {
		getOut, e := c.cfg.Src.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(c.cfg.SrcBucket),
			Key:    aws.String(key),
		})
		if e != nil {
			return fmt.Errorf("GET %s: %w", key, e)
		}
		defer getOut.Body.Close()

		_, e = c.cfg.Upload.Upload(ctx, &s3.PutObjectInput{
			Bucket:             aws.String(c.cfg.DstBucket),
			Key:                aws.String(dst),
			Body:               getOut.Body,
			ContentLength:      aws.Int64(size),
			ContentType:        getOut.ContentType,
			ContentEncoding:    getOut.ContentEncoding,
			ContentDisposition: getOut.ContentDisposition,
			ContentLanguage:    getOut.ContentLanguage,
			CacheControl:       getOut.CacheControl,
			Expires:            getOut.Expires,
			Metadata:           head.Metadata,
		})
		if e != nil {
			return fmt.Errorf("upload %s: %w", dst, e)
		}
		return nil
	})

	if err != nil {
		if retry.IsNotFound(err) {
			atomic.AddInt64(&stats.Skip404, 1)
			atomic.AddInt64(&stats.Processed, 1)
			return Result{Key: key, Status: StatusSkip404}
		}
		atomic.AddInt64(&stats.SkipErr, 1)
		atomic.AddInt64(&stats.Processed, 1)
		return Result{Key: key, Status: StatusSkipError, Err: err}
	}

	atomic.AddInt64(&stats.Success, 1)
	atomic.AddInt64(&stats.Bytes, size)
	atomic.AddInt64(&stats.Processed, 1)
	return Result{Key: key, Status: StatusSuccess, Bytes: size}
}

func (c *Copier) headWithRetry(ctx context.Context, key string) (*s3.HeadObjectOutput, error) {
	var out *s3.HeadObjectOutput
	err := c.cfg.Retrier.Do(ctx, func() error {
		var e error
		out, e = c.cfg.Src.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket: aws.String(c.cfg.SrcBucket),
			Key:    aws.String(key),
		})
		return e
	})
	return out, err
}

func (c *Copier) dstKey(key string) string {
	if c.cfg.DstPrefix == "" {
		return key
	}
	return c.cfg.DstPrefix + "/" + key
}
