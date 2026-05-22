package retry

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func makeHTTPErr(code int) error {
	return &awshttp.ResponseError{
		ResponseError: &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{
				Response: &http.Response{StatusCode: code},
			},
		},
	}
}

// fastRetrier returns a Retrier with near-zero delays for tests.
// BaseDelay must be ≥ 4ns so that BaseDelay/4 ≥ 1, avoiding rand.Int64N(0) panic.
func fastRetrier(maxAttempts int) *Retrier {
	return &Retrier{
		MaxAttempts: maxAttempts,
		BaseDelay:   4 * time.Nanosecond,
		MaxDelay:    4 * time.Nanosecond,
		Multiplier:  1.0,
	}
}

func TestDo_SuccessFirstAttempt(t *testing.T) {
	r := fastRetrier(3)
	calls := 0

	err := r.Do(context.Background(), func() error {
		calls++
		return nil
	})

	require.NoError(t, err)
	assert.Equal(t, 1, calls)
}

func TestDo_RetriesThenSucceeds(t *testing.T) {
	r := fastRetrier(5)
	calls := 0

	err := r.Do(context.Background(), func() error {
		calls++
		if calls < 3 {
			return makeHTTPErr(http.StatusTooManyRequests)
		}
		return nil
	})

	require.NoError(t, err)
	assert.Equal(t, 3, calls)
}

func TestDo_ExhaustMaxAttempts(t *testing.T) {
	const maxAttempts = 4
	r := fastRetrier(maxAttempts)
	calls := 0

	err := r.Do(context.Background(), func() error {
		calls++
		return makeHTTPErr(http.StatusInternalServerError)
	})

	require.Error(t, err)
	assert.Equal(t, maxAttempts, calls)
}

func TestDo_NonRetryableImmediateReturn(t *testing.T) {
	r := fastRetrier(5)
	calls := 0

	err := r.Do(context.Background(), func() error {
		calls++
		return makeHTTPErr(http.StatusBadRequest)
	})

	require.Error(t, err)
	assert.Equal(t, 1, calls)
}

func TestDo_ContextCanceled(t *testing.T) {
	r := fastRetrier(5)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	calls := 0
	err := r.Do(ctx, func() error {
		calls++
		return nil
	})

	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 0, calls)
}

func TestIsRetryable_Codes(t *testing.T) {
	tests := []struct {
		code int
		want bool
	}{
		{http.StatusTooManyRequests, true},
		{http.StatusInternalServerError, true},
		{http.StatusServiceUnavailable, true},
		{http.StatusGatewayTimeout, true},
		{http.StatusNotFound, false},
		{http.StatusBadRequest, false},
	}

	for _, tc := range tests {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			assert.Equal(t, tc.want, IsRetryable(makeHTTPErr(tc.code)))
		})
	}

	t.Run("nil", func(t *testing.T) {
		assert.False(t, IsRetryable(nil))
	})
}

func TestIsRetryable_UnknownError(t *testing.T) {
	assert.True(t, IsRetryable(errors.New("network error")))
}

func TestIsNotFound(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"404", makeHTTPErr(http.StatusNotFound), true},
		{"200", makeHTTPErr(http.StatusOK), false},
		{"500", makeHTTPErr(http.StatusInternalServerError), false},
		{"nil", nil, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsNotFound(tc.err))
		})
	}
}
