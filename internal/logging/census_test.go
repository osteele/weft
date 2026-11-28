package logging

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReadCensusRecentWindowAndClassification(t *testing.T) {
	path := filepath.Join(t.TempDir(), "daemon.log")
	data := `{"time":"2026-11-01T00:00:00Z","level":"WARN","msg":"cannot destroy instance without provider instance ID; deferring terminal status","instance":"wi8391"}` + "\n" +
		`{"time":"2026-11-02T00:00:00Z","level":"WARN","msg":"cannot destroy instance without provider instance ID; deferring terminal status","instance":"wi8391"}` + "\n" +
		`{"time":"2026-11-03T00:00:00Z","level":"INFO","msg":"ordinary information"}` + "\n" +
		`{"time":"2026-11-04T00:00:00Z","level":"ERROR","msg":"private error detail"}` + "\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadCensus(context.Background(), path, 3)
	if err != nil {
		t.Fatal(err)
	}
	if got.WindowLines != 3 || got.WarningErrorLines != 2 || got.Unclassified != 1 || !got.Complete {
		t.Fatalf("unexpected census: %+v", got)
	}
	groups := map[string]CensusCount{}
	for _, count := range got.Counts {
		groups[count.Site] = count
	}
	classified, unclassified := groups["campaign.destroy.missing_provider_instance_id"], groups["unclassified"]
	if len(groups) != 2 || classified.Subject != "wi8391" || classified.Count != 1 ||
		classified.First == nil || classified.First.Format(time.RFC3339) != "2026-11-02T00:00:00Z" ||
		unclassified.Count != 1 || unclassified.Subject != "unknown" {
		t.Fatalf("three-line membership: %+v", got.Counts)
	}
	got, err = ReadCensus(context.Background(), path, 4)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range got.Counts {
		if c.Site == "campaign.destroy.missing_provider_instance_id" {
			if c.Subject != "wi8391" || c.Count != 2 || c.First == nil || c.Last == nil {
				t.Fatalf("classification: %+v", c)
			}
			return
		}
	}
	t.Fatalf("expected classified repeated warning: %+v", got.Counts)
}

func TestReadCensusMixedFormatsUnknownMalformedAndMissingTime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "daemon.log")
	data := `time=2026-11-01T00:00:00Z level=WARN msg="poll edge inbox: SignatureDoesNotMatch" host=host-a` + "\n" +
		`{"level":"WARN","msg":"other warning"}` + "\n" +
		`{"level":` + "\n" +
		`ordinary informational message` + "\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadCensus(context.Background(), path, 10)
	if err != nil {
		t.Fatal(err)
	}
	if got.Complete || got.Malformed != 1 || got.WarningErrorLines != 2 || got.Unclassified != 1 {
		t.Fatalf("unexpected diagnostics/counts: %+v", got)
	}
	for _, c := range got.Counts {
		if c.Site == "unclassified" && (c.First != nil || c.Last != nil) {
			t.Fatalf("missing timestamp must stay unknown: %+v", c)
		}
	}
}

func TestReadCensusMissingAndCanceled(t *testing.T) {
	if _, err := ReadCensus(context.Background(), filepath.Join(t.TempDir(), "absent"), 2); err == nil {
		t.Fatal("expected missing source error")
	}
	path := filepath.Join(t.TempDir(), "empty")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ReadCensus(ctx, path, 2); err == nil {
		t.Fatal("expected cancellation")
	}
}
