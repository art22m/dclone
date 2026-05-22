package progress

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestFormatBytes(t *testing.T) {
	tests := []struct {
		input int64
		want  string
	}{
		{0, "0 B"},
		{500, "500 B"},
		{1536, "1.50 KB"},
		{2 * 1024 * 1024, "2.00 MB"},
		{3 * 1024 * 1024 * 1024, "3.00 GB"},
		{4 * 1024 * 1024 * 1024 * 1024, "4.00 TB"},
	}

	for _, tc := range tests {
		assert.Equal(t, tc.want, formatBytes(tc.input), "formatBytes(%d)", tc.input)
	}
}

func TestFormatDuration(t *testing.T) {
	tests := []struct {
		input time.Duration
		want  string
	}{
		{45 * time.Second, "0m45s"},
		{90 * time.Second, "1m30s"},
		{3661 * time.Second, "1h01m01s"},
	}

	for _, tc := range tests {
		assert.Equal(t, tc.want, formatDuration(tc.input), "formatDuration(%v)", tc.input)
	}
}

func TestNew_InitialValues(t *testing.T) {
	_, stats := New(1000, 200)

	assert.Equal(t, int64(1000), atomic.LoadInt64(&stats.Total))
	assert.Equal(t, int64(200), atomic.LoadInt64(&stats.AlreadyDone))
	assert.Equal(t, int64(0), atomic.LoadInt64(&stats.Processed))
	assert.Equal(t, int64(0), atomic.LoadInt64(&stats.Success))
	assert.Equal(t, int64(0), atomic.LoadInt64(&stats.Skip404))
	assert.Equal(t, int64(0), atomic.LoadInt64(&stats.SkipErr))
	assert.Equal(t, int64(0), atomic.LoadInt64(&stats.Bytes))
}
