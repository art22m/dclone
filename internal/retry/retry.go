package retry

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
)

// Retrier performs exponential-backoff retries for retryable S3 errors.
type Retrier struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	Multiplier  float64
}

func Default() *Retrier {
	return &Retrier{
		MaxAttempts: 5,
		BaseDelay:   time.Second,
		MaxDelay:    30 * time.Second,
		Multiplier:  2.0,
	}
}

// Do executes fn, retrying on retryable errors with jittered exponential backoff.
// Returns the last error if all attempts are exhausted.
func (r *Retrier) Do(ctx context.Context, fn func() error) error {
	delay := r.BaseDelay
	var lastErr error

	for attempt := range r.MaxAttempts {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		lastErr = fn()
		if lastErr == nil {
			return nil
		}

		if !IsRetryable(lastErr) {
			return lastErr
		}

		if attempt < r.MaxAttempts-1 {
			jitter := time.Duration(rand.Int64N(int64(delay) / 4))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay + jitter):
			}
			delay = time.Duration(float64(delay) * r.Multiplier)
			if delay > r.MaxDelay {
				delay = r.MaxDelay
			}
		}
	}

	return lastErr
}

// IsRetryable reports whether the error is a transient S3/HTTP error worth retrying.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) {
		code := respErr.HTTPStatusCode()
		return code == http.StatusTooManyRequests ||
			code == http.StatusInternalServerError ||
			code == http.StatusServiceUnavailable ||
			code == http.StatusGatewayTimeout
	}
	// Context errors are never retryable.
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	// Treat unknown/network errors as retryable.
	return true
}

// IsNotFound reports whether the error is an HTTP 404.
func IsNotFound(err error) bool {
	if err == nil {
		return false
	}
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) {
		return respErr.HTTPStatusCode() == http.StatusNotFound
	}
	return false
}
