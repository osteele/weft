package logging

import (
	"bytes"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCoalescerFirstRepeatScheduleAndLatestEvidence(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	logger := Setup(&output, "text")
	c := NewCoalescer()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c.now = func() time.Time { return now }
	c.Warn(logger, SiteHostTelemetry, "42", "failed to sync host telemetry", "job_id", 42, "error", "first")
	now = now.Add(time.Second - time.Millisecond)
	c.Warn(logger, SiteHostTelemetry, "42", "failed to sync host telemetry", "job_id", 42, "error", "latest")
	if strings.Count(output.String(), "failed to sync host telemetry") != 1 {
		t.Fatalf("repeat emitted before boundary: %s", output.String())
	}
	now = now.Add(time.Millisecond)
	c.Warn(logger, SiteHostTelemetry, "42", "failed to sync host telemetry", "job_id", 42, "error", "latest")
	got := output.String()
	if strings.Count(got, "failed to sync host telemetry") != 2 || !strings.Contains(got, "repeat_count_since_last_emission=2") || !strings.Contains(got, "repeat_count_cumulative=2") || !strings.Contains(got, "latest") {
		t.Fatalf("summary missing counts/latest evidence: %s", got)
	}
	now = now.Add(2*time.Second - time.Nanosecond)
	c.Warn(logger, SiteHostTelemetry, "42", "failed to sync host telemetry", "job_id", 42, "error", "later")
	if strings.Count(output.String(), "failed to sync host telemetry") != 2 {
		t.Fatal("second interval emitted early")
	}
	now = now.Add(time.Nanosecond)
	c.Warn(logger, SiteHostTelemetry, "42", "failed to sync host telemetry", "job_id", 42, "error", "later")
	if strings.Count(output.String(), "failed to sync host telemetry") != 3 {
		t.Fatalf("growing interval summary missing: %s", output.String())
	}
}

func TestCoalescerSeparatesSitesSubjectsBoundsAndExpires(t *testing.T) {
	c := NewCoalescer()
	now := time.Now()
	c.now = func() time.Time { return now }
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	logger := Setup(&bytes.Buffer{}, "text")
	c.Warn(logger, SiteHostTelemetry, "1", "failure")
	c.Warn(logger, SiteHostTelemetry, "2", "failure")
	c.Warn(logger, SiteFinalizeStuckJobs, "1", "failure")
	if len(c.states) != 3 {
		t.Fatalf("independent identities collapsed: %d", len(c.states))
	}
	for i := 0; i < coalesceMaxKeys+1; i++ {
		c.Warn(logger, SiteHostTelemetry, strconv.Itoa(i), "failure")
	}
	if len(c.states) != coalesceMaxKeys {
		t.Fatalf("state bound = %d", len(c.states))
	}
	now = now.Add(coalesceIdleTTL)
	c.Warn(logger, SiteHostTelemetry, "fresh", "failure")
	if len(c.states) != 1 {
		t.Fatalf("idle state not expired: %d", len(c.states))
	}
}

func TestCoalescerUnknownSiteAndInvalidSubjectRemainImmediate(t *testing.T) {
	var output bytes.Buffer
	c := NewCoalescer()
	logger := slog.New(slog.NewTextHandler(&output, nil))
	for i := 0; i < 2; i++ {
		c.Warn(logger, "unclassified.site", "subject", "ordinary warning")
	}
	if strings.Count(output.String(), "ordinary warning") != 2 {
		t.Fatalf("unknown site suppressed: %s", output.String())
	}
}

func TestDaemonCoalescingOptInAndRedaction(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	var output bytes.Buffer
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	logger := Setup(&output, "text")
	WarnDaemonCoalesced(logger, SiteHostTelemetry, "1", "failed to sync host telemetry", "error", "Authorization: Bearer "+secret)
	WarnDaemonCoalesced(logger, SiteHostTelemetry, "1", "failed to sync host telemetry", "error", "Authorization: Bearer "+secret)
	if strings.Count(output.String(), "failed to sync host telemetry") != 2 {
		t.Fatal("ordinary CLI calls unexpectedly coalesced")
	}
	output.Reset()
	finish := EnableDaemonCoalescing(logger)
	WarnDaemonCoalesced(logger, SiteHostTelemetry, "1", "failed to sync host telemetry", "error", "Authorization: Bearer "+secret)
	WarnDaemonCoalesced(logger, SiteHostTelemetry, "1", "failed to sync host telemetry", "error", "Authorization: Bearer "+secret)
	finish()
	got := output.String()
	if strings.Contains(got, secret) || !strings.Contains(got, "<redacted>") {
		t.Fatalf("redaction bypassed: %s", got)
	}
	if strings.Count(got, "failed to sync host telemetry") != 2 {
		t.Fatalf("pending summary not flushed: %s", got)
	}
}

func TestCoalescerConcurrentAndAttrsPreserveHandler(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	var output bytes.Buffer
	logger := Setup(&output, "text").WithGroup("sync").With("component", "worker")
	c := NewCoalescer()
	now := time.Now()
	c.now = func() time.Time { return now }
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); c.Warn(logger, SiteHostTelemetry, "7", "failure", "job_id", 7) }()
	}
	wg.Wait()
	if len(c.states) != 1 {
		t.Fatalf("concurrent key state = %d", len(c.states))
	}
	if !strings.Contains(output.String(), "sync.component=worker") {
		t.Fatalf("WithAttrs/WithGroup were lost: %s", output.String())
	}
	now = now.Add(time.Second)
	c.Warn(logger, SiteHostTelemetry, "7", "latest failure", "job_id", 7, "error", "latest-detail")
	if !strings.Contains(output.String(), "latest failure") || !strings.Contains(output.String(), "latest-detail") || !strings.Contains(output.String(), "sync.component=worker") {
		t.Fatalf("summary lost latest evidence or inherited context: %s", output.String())
	}
}

func TestCoalescerFlushSnapshotsNestedContextAcrossDefaultChange(t *testing.T) {
	var source, replacement bytes.Buffer
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	sourceLogger := Setup(&source, "text").With("tenant", "alpha").WithGroup("worker").With("component", "sync")
	c := NewCoalescer()
	c.Warn(sourceLogger, SiteHostTelemetry, "host-1", "host telemetry failed", "error", "Authorization: Bearer 0123456789abcdef0123456789abcdef")
	c.Warn(sourceLogger, SiteHostTelemetry, "host-1", "host telemetry failed", "error", "Authorization: Bearer 0123456789abcdef0123456789abcdef")
	Setup(&replacement, "text")
	c.Flush(nil)
	got := replacement.String()
	if !strings.Contains(got, "worker.component=sync") || !strings.Contains(got, "tenant=alpha") {
		t.Fatalf("flush lost bounded inherited context: %s", got)
	}
	if strings.Contains(got, "0123456789abcdef") || !strings.Contains(got, "<redacted>") {
		t.Fatalf("flush bypassed redaction: %s", got)
	}
	if strings.Contains(source.String(), "repeat_count_since_last_emission") {
		t.Fatalf("summary was not routed through changed default: %s", source.String())
	}
}

func TestCoalescerUnsupportedContextStaysImmediate(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&output, nil)).With("private", "context")
	c := NewCoalescer()
	for i := 0; i < 2; i++ {
		c.Warn(logger, SiteHostTelemetry, "host-1", "failure")
	}
	if strings.Count(output.String(), "failure") != 2 || len(c.states) != 0 {
		t.Fatalf("uninspectable logger context was coalesced: %s", output.String())
	}
}
