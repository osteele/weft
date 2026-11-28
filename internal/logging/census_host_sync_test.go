package logging

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// hostSyncBudgetWarning is the warning text syncorch reports and
// cmd/daemon_host_sync.go forwards in the detail attribute.
const hostSyncBudgetWarning = "daemon host sync exceeded 35s; state remains unknown"

// emitHostSyncBudget mirrors the daemon's structured budget emitter.
func emitHostSyncBudget(c *Coalescer, logger *slog.Logger) {
	c.Warn(logger, SiteDaemonHostUnknown, "host-sync-budget", "daemon host sync", "source", "host-sync-budget", "detail", hostSyncBudgetWarning)
}

func TestCensusClassifiesHostSyncBudgetFirstEmissionAndSummaries(t *testing.T) {
	originalLogger, originalLevel := slog.Default(), GetLevel()
	t.Cleanup(func() { slog.SetDefault(originalLogger); SetLevel(originalLevel) })
	SetLevel(slog.LevelInfo)
	for _, mode := range []string{"text", "json"} {
		t.Run(mode, func(t *testing.T) {
			var source bytes.Buffer
			logger := Setup(&source, mode)
			c := NewCoalescer()
			now := time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)
			c.now = func() time.Time { return now }
			emitHostSyncBudget(c, logger) // first emission
			now = now.Add(time.Second)
			emitHostSyncBudget(c, logger) // interval summary
			now = now.Add(100 * time.Millisecond)
			emitHostSyncBudget(c, logger) // pending until cleanup
			c.Flush(logger)               // cleanup summary
			// An unrelated host-sync warning is not this site.
			logger.Warn("daemon host sync", "detail", "inventory dispatch failed")

			emitted := source.String()
			if got := strings.Count(emitted, "coalesced_site"); got != 2 {
				t.Fatalf("positive control: want 2 summary records, got %d:\n%s", got, emitted)
			}
			if got := strings.Count(emitted, "\n"); got != 4 {
				t.Fatalf("want 4 physical lines, got %d:\n%s", got, emitted)
			}
			path := filepath.Join(t.TempDir(), "daemon.log")
			if err := os.WriteFile(path, source.Bytes(), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := ReadCensus(context.Background(), path, 20)
			if err != nil || !got.Complete || got.WarningErrorLines != 4 || got.Unclassified != 1 {
				t.Fatalf("census of native %s output: %+v, %v\n%s", mode, got, err, emitted)
			}
			groups := map[censusKey]int64{}
			for _, count := range got.Counts {
				groups[censusKey{count.Site, count.Subject}] = count.Count
			}
			// Physical lines, not coalesced observation counts.
			if groups[censusKey{SiteDaemonHostUnknown, "host-sync-budget"}] != 3 || groups[censusKey{"unclassified", "unknown"}] != 1 || len(groups) != 2 {
				t.Fatalf("budget first emission and summaries not classified together: %+v", got.Counts)
			}
			if err := got.Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCensusHostSyncBudgetLiteralFormsAndCoalescedSiteValidation(t *testing.T) {
	lines := []string{
		// First emission, JSON and text handler forms.
		`{"time":"2026-11-18T10:00:00Z","level":"WARN","msg":"daemon host sync","source":"host-sync-budget","detail":"daemon host sync exceeded 35s; state remains unknown"}`,
		`time="2026-11-18 10:00:00.000" level=WARN msg="daemon host sync" source=host-sync-budget detail="daemon host sync exceeded 35s; state remains unknown"`,
		// Summary records, JSON and text handler forms.
		`{"time":"2026-11-18T10:00:01Z","level":"WARN","msg":"daemon host sync","source":"host-sync-budget","detail":"daemon host sync exceeded 35s; state remains unknown","coalesced_site":"daemon.host_sync.state_unknown","subject":"host-sync-budget","repeat_count_since_last_emission":1,"repeat_count_cumulative":1,"first_observed":"2026-11-18T10:00:00Z","last_observed":"2026-11-18T10:00:01Z"}`,
		`time="2026-11-18 10:00:03.000" level=WARN msg="daemon host sync" source=host-sync-budget detail="daemon host sync exceeded 35s; state remains unknown" coalesced_site=daemon.host_sync.state_unknown subject=host-sync-budget repeat_count_since_last_emission=2 repeat_count_cumulative=3 first_observed="2026-11-18 10:00:00.000" last_observed="2026-11-18 10:00:03.000" coalesced_flush_reason=cleanup`,
		// A summary whose retained attributes lost source still belongs to its site.
		`{"level":"WARN","msg":"daemon host sync","coalesced_site":"daemon.host_sync.state_unknown","subject":"host-sync-budget","coalesced_details_truncated":true}`,
		// Host-unknown summaries keep the first emission's host subject.
		`{"level":"WARN","msg":"daemon host status unknown","host":"host-a","reason":"slow","coalesced_site":"daemon.host_sync.state_unknown","subject":"host-a"}`,
		// Forged or unsafe coalescer fields never invent sites or subjects.
		`{"level":"WARN","msg":"daemon host sync","coalesced_site":"forged.site","subject":"host-sync-budget"}`,
		`{"level":"WARN","msg":"other warning","coalesced_site":"daemon.host_sync.state_unknown","subject":"private token"}`,
		// Same message from a different source is not the budget emitter.
		`{"level":"WARN","msg":"daemon host sync","source":"inventory","detail":"inventory dispatch failed"}`,
	}
	path := filepath.Join(t.TempDir(), "daemon.log")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadCensus(context.Background(), path, 20)
	if err != nil || !got.Complete || got.WarningErrorLines != int64(len(lines)) || got.Unclassified != 2 {
		t.Fatalf("literal host-sync forms: %+v, %v", got, err)
	}
	groups := map[censusKey]int64{}
	for _, count := range got.Counts {
		groups[censusKey{count.Site, count.Subject}] = count.Count
	}
	if groups[censusKey{SiteDaemonHostUnknown, "host-sync-budget"}] != 5 ||
		groups[censusKey{SiteDaemonHostUnknown, "host-a"}] != 1 ||
		groups[censusKey{SiteDaemonHostUnknown, "unknown"}] != 1 ||
		groups[censusKey{"unclassified", "unknown"}] != 2 || len(groups) != 4 {
		t.Fatalf("host-sync classification: %+v", got.Counts)
	}
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
}
