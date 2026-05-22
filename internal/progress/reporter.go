package progress

import (
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"time"
)

// Stats holds atomic counters for the copy run.
type Stats struct {
	Total       int64 // total objects to process (excluding already-done chunks)
	AlreadyDone int64 // objects skipped because their chunk had a .done file

	Processed int64 // total finished (success + skip404 + skipErr)
	Success   int64 // objects successfully copied
	Skip404   int64 // objects skipped due to 404 on source
	SkipErr   int64 // objects skipped due to non-retryable or exhausted-retry errors
	Bytes     int64 // bytes transferred
}

// Reporter prints periodic progress to stderr.
type Reporter struct {
	stats     *Stats
	startTime time.Time
	interval  time.Duration
	out       io.Writer
}

func New(total, alreadyDone int64) (*Reporter, *Stats) {
	s := &Stats{}
	atomic.StoreInt64(&s.Total, total)
	atomic.StoreInt64(&s.AlreadyDone, alreadyDone)
	return &Reporter{
		stats:     s,
		interval:  3 * time.Second,
		startTime: time.Now(),
		out:       os.Stderr,
	}, s
}

// Run periodically prints progress until ctx is cancelled. Call in a goroutine.
func (r *Reporter) Run(done <-chan struct{}) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.print()
		case <-done:
			r.print()
			return
		}
	}
}

func (r *Reporter) print() {
	s := r.stats
	total := atomic.LoadInt64(&s.Total)
	processed := atomic.LoadInt64(&s.Processed)
	success := atomic.LoadInt64(&s.Success)
	skip404 := atomic.LoadInt64(&s.Skip404)
	skipErr := atomic.LoadInt64(&s.SkipErr)
	bytes := atomic.LoadInt64(&s.Bytes)
	alreadyDone := atomic.LoadInt64(&s.AlreadyDone)

	elapsed := time.Since(r.startTime).Seconds()
	var speed float64
	if elapsed > 0 {
		speed = float64(processed) / elapsed
	}

	var pct float64
	if total > 0 {
		pct = float64(processed) / float64(total) * 100
	}

	var eta string
	remaining := total - processed
	if speed > 0 && remaining > 0 {
		etaSec := float64(remaining) / speed
		eta = formatDuration(time.Duration(etaSec * float64(time.Second)))
	} else {
		eta = "?"
	}

	fmt.Fprintf(r.out,
		"\r[%s] %d/%d (%.2f%%) | ok:%d 404:%d err:%d | %.0f obj/s | ETA:%s | data:%s | skip_chunks:%d    ",
		time.Now().Format("15:04:05"),
		processed, total, pct,
		success, skip404, skipErr,
		speed,
		eta,
		formatBytes(bytes),
		alreadyDone,
	)
}

// PrintSummary prints a final summary line.
func (r *Reporter) PrintSummary() {
	s := r.stats
	elapsed := time.Since(r.startTime)
	processed := atomic.LoadInt64(&s.Processed)
	success := atomic.LoadInt64(&s.Success)
	skip404 := atomic.LoadInt64(&s.Skip404)
	skipErr := atomic.LoadInt64(&s.SkipErr)
	bytes := atomic.LoadInt64(&s.Bytes)
	alreadyDone := atomic.LoadInt64(&s.AlreadyDone)

	fmt.Fprintf(r.out, "\n\n=== Done in %s ===\n", elapsed.Round(time.Second))
	fmt.Fprintf(r.out, "  Processed : %d\n", processed)
	fmt.Fprintf(r.out, "  Copied    : %d (%s)\n", success, formatBytes(bytes))
	fmt.Fprintf(r.out, "  Skipped 404: %d\n", skip404)
	fmt.Fprintf(r.out, "  Skipped err: %d\n", skipErr)
	fmt.Fprintf(r.out, "  Chunks already done: %d objects\n", alreadyDone)
}

func formatBytes(b int64) string {
	const (
		_  = iota
		KB = 1 << (10 * iota)
		MB
		GB
		TB
	)
	switch {
	case b >= TB:
		return fmt.Sprintf("%.2f TB", float64(b)/TB)
	case b >= GB:
		return fmt.Sprintf("%.2f GB", float64(b)/GB)
	case b >= MB:
		return fmt.Sprintf("%.2f MB", float64(b)/MB)
	case b >= KB:
		return fmt.Sprintf("%.2f KB", float64(b)/KB)
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func formatDuration(d time.Duration) string {
	d = d.Round(time.Second)
	h := int(d.Hours())
	m := int(d.Minutes()) % 60
	s := int(d.Seconds()) % 60
	if h > 0 {
		return fmt.Sprintf("%dh%02dm%02ds", h, m, s)
	}
	return fmt.Sprintf("%dm%02ds", m, s)
}
