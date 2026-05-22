package copier

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/art22m/dclone/internal/progress"
	"github.com/art22m/dclone/internal/retry"
)

// ---------------------------------------------------------------------------
// Mock types
// ---------------------------------------------------------------------------

type mockSrc struct {
	headFn    func(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	getFn     func(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	headCalls int
	getCalls  int
}

func (m *mockSrc) HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	m.headCalls++
	return m.headFn(ctx, params, optFns...)
}

func (m *mockSrc) GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	m.getCalls++
	return m.getFn(ctx, params, optFns...)
}

type mockUploader struct {
	uploadedInputs []*s3.PutObjectInput
	err            error
}

func (m *mockUploader) Upload(_ context.Context, input *s3.PutObjectInput) (*manager.UploadOutput, error) {
	m.uploadedInputs = append(m.uploadedInputs, input)
	if m.err != nil {
		return nil, m.err
	}
	return &manager.UploadOutput{}, nil
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func makeHTTPErr(code int) error {
	return &awshttp.ResponseError{
		ResponseError: &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{
				Response: &http.Response{StatusCode: code},
			},
		},
	}
}

// fastRetrier returns a Retrier with near-zero delays.
// BaseDelay must be ≥ 4ns to avoid rand.Int64N(0) panic in the jitter calculation.
func fastRetrier(maxAttempts int) *retry.Retrier {
	return &retry.Retrier{
		MaxAttempts: maxAttempts,
		BaseDelay:   4 * time.Nanosecond,
		MaxDelay:    4 * time.Nanosecond,
		Multiplier:  1,
	}
}

func okHead(size int64, meta map[string]string) func(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return func(_ context.Context, _ *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
		return &s3.HeadObjectOutput{ContentLength: aws.Int64(size), Metadata: meta}, nil
	}
}

func okGet(body string) func(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return func(_ context.Context, _ *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
		return &s3.GetObjectOutput{Body: io.NopCloser(strings.NewReader(body))}, nil
	}
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestCopy_Success(t *testing.T) {
	src := &mockSrc{
		headFn: okHead(100, map[string]string{"x": "y"}),
		getFn:  okGet("data"),
	}
	up := &mockUploader{}

	c := New(Config{
		Src: src, Upload: up,
		SrcBucket: "src", DstBucket: "dst", DstPrefix: "prefix",
		Retrier: fastRetrier(1),
	})

	stats := &progress.Stats{}
	result := c.Copy(context.Background(), "obj.txt", stats)

	assert.Equal(t, StatusSuccess, result.Status)
	assert.Equal(t, int64(100), result.Bytes)
	assert.Equal(t, int64(1), atomic.LoadInt64(&stats.Success))
	assert.Equal(t, int64(1), atomic.LoadInt64(&stats.Processed))

	require.Len(t, up.uploadedInputs, 1)
	in := up.uploadedInputs[0]
	assert.Equal(t, "dst", aws.ToString(in.Bucket))
	assert.Equal(t, "prefix/obj.txt", aws.ToString(in.Key))
	assert.Equal(t, "y", in.Metadata["x"])
}

func TestCopy_Head404(t *testing.T) {
	src := &mockSrc{
		headFn: func(_ context.Context, _ *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
			return nil, makeHTTPErr(http.StatusNotFound)
		},
		getFn: func(_ context.Context, _ *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
			t.Fatal("GetObject must not be called on HEAD 404")
			return nil, nil
		},
	}
	up := &mockUploader{}

	c := New(Config{Src: src, Upload: up, SrcBucket: "src", DstBucket: "dst", Retrier: fastRetrier(1)})

	stats := &progress.Stats{}
	result := c.Copy(context.Background(), "missing.txt", stats)

	assert.Equal(t, StatusSkip404, result.Status)
	assert.Equal(t, int64(1), atomic.LoadInt64(&stats.Skip404))
	assert.Equal(t, int64(0), atomic.LoadInt64(&stats.SkipErr))
	assert.Equal(t, int64(1), atomic.LoadInt64(&stats.Processed))
	assert.Equal(t, 0, src.getCalls)
}

func TestCopy_Get404(t *testing.T) {
	src := &mockSrc{
		headFn: okHead(100, nil),
		getFn: func(_ context.Context, _ *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
			return nil, makeHTTPErr(http.StatusNotFound)
		},
	}
	up := &mockUploader{}

	c := New(Config{Src: src, Upload: up, SrcBucket: "src", DstBucket: "dst", Retrier: fastRetrier(1)})

	stats := &progress.Stats{}
	result := c.Copy(context.Background(), "vanished.txt", stats)

	assert.Equal(t, StatusSkip404, result.Status)
	assert.Equal(t, int64(1), atomic.LoadInt64(&stats.Skip404))
	assert.Equal(t, int64(0), atomic.LoadInt64(&stats.SkipErr))
	assert.Equal(t, int64(1), atomic.LoadInt64(&stats.Processed))
}

func TestCopy_HeadError_Retryable_ThenSuccess(t *testing.T) {
	src := &mockSrc{getFn: okGet("")}
	src.headFn = func(_ context.Context, _ *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
		if src.headCalls == 1 { // first call (headCalls incremented before headFn)
			return nil, makeHTTPErr(http.StatusTooManyRequests)
		}
		return &s3.HeadObjectOutput{ContentLength: aws.Int64(0)}, nil
	}
	up := &mockUploader{}

	c := New(Config{Src: src, Upload: up, SrcBucket: "src", DstBucket: "dst", Retrier: fastRetrier(3)})

	stats := &progress.Stats{}
	result := c.Copy(context.Background(), "obj.txt", stats)

	assert.Equal(t, StatusSuccess, result.Status)
	assert.Equal(t, 2, src.headCalls)
}

func TestCopy_HeadError_Exhausted(t *testing.T) {
	src := &mockSrc{
		headFn: func(_ context.Context, _ *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
			return nil, makeHTTPErr(http.StatusInternalServerError)
		},
	}
	up := &mockUploader{}

	c := New(Config{Src: src, Upload: up, SrcBucket: "src", DstBucket: "dst", Retrier: fastRetrier(3)})

	stats := &progress.Stats{}
	result := c.Copy(context.Background(), "obj.txt", stats)

	assert.Equal(t, StatusSkipError, result.Status)
	assert.NotNil(t, result.Err)
	assert.Equal(t, 3, src.headCalls)
}

func TestCopy_UploadError(t *testing.T) {
	src := &mockSrc{headFn: okHead(10, nil), getFn: okGet("helloworld")}
	up := &mockUploader{err: makeHTTPErr(http.StatusServiceUnavailable)}

	c := New(Config{Src: src, Upload: up, SrcBucket: "src", DstBucket: "dst", Retrier: fastRetrier(1)})

	stats := &progress.Stats{}
	result := c.Copy(context.Background(), "obj.txt", stats)

	assert.Equal(t, StatusSkipError, result.Status)
	assert.Equal(t, int64(1), atomic.LoadInt64(&stats.SkipErr))
}

func TestCopy_DstKeyPrefix(t *testing.T) {
	src := &mockSrc{headFn: okHead(0, nil), getFn: okGet("")}
	up := &mockUploader{}

	c := New(Config{
		Src: src, Upload: up,
		SrcBucket: "src", DstBucket: "dst", DstPrefix: "my-src-bucket",
		Retrier: fastRetrier(1),
	})

	c.Copy(context.Background(), "path/to/obj.txt", &progress.Stats{})

	require.Len(t, up.uploadedInputs, 1)
	assert.Equal(t, "my-src-bucket/path/to/obj.txt", aws.ToString(up.uploadedInputs[0].Key))
}

func TestCopy_NoDstPrefix(t *testing.T) {
	src := &mockSrc{headFn: okHead(0, nil), getFn: okGet("")}
	up := &mockUploader{}

	c := New(Config{
		Src: src, Upload: up,
		SrcBucket: "src", DstBucket: "dst", DstPrefix: "",
		Retrier: fastRetrier(1),
	})

	c.Copy(context.Background(), "path/to/obj.txt", &progress.Stats{})

	require.Len(t, up.uploadedInputs, 1)
	assert.Equal(t, "path/to/obj.txt", aws.ToString(up.uploadedInputs[0].Key))
}

func TestCopy_MetadataPassthrough(t *testing.T) {
	wantMeta := map[string]string{"foo": "bar", "baz": "qux"}
	src := &mockSrc{headFn: okHead(0, wantMeta), getFn: okGet("")}
	up := &mockUploader{}

	c := New(Config{Src: src, Upload: up, SrcBucket: "src", DstBucket: "dst", Retrier: fastRetrier(1)})

	c.Copy(context.Background(), "obj.txt", &progress.Stats{})

	require.Len(t, up.uploadedInputs, 1)
	assert.Equal(t, wantMeta, up.uploadedInputs[0].Metadata)
}
