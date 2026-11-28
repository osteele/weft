package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCensusPhysicalWindowBoundaries(t *testing.T) {
	for _, newline := range []string{"\n", "\r\n"} {
		for _, finalNewline := range []bool{false, true} {
			for _, window := range []int{2, 3} {
				t.Run(fmt.Sprintf("crlf=%t/final=%t/window=%d", newline == "\r\n", finalNewline, window), func(t *testing.T) {
					records := []string{
						`{"level":"WARN","msg":"` + censusProviderMessage + `","instance":"wi1"}`,
						`{"level":"INFO","msg":"` + strings.Repeat("x", 70_000) + `"}`,
						`{"level":"WARN","msg":"` + censusProviderMessage + `","instance":"wi2"}`,
						`{"level":"ERROR","msg":"unclassified detail"}`,
					}
					data := strings.Join(records, newline)
					if finalNewline {
						data += newline
					}
					path := filepath.Join(t.TempDir(), "daemon.log")
					if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
						t.Fatal(err)
					}
					got, err := ReadCensus(t.Context(), path, window)
					if err != nil {
						t.Fatal(err)
					}
					start := 0
					for _, record := range records[:len(records)-window] {
						start += len(record) + len(newline)
					}
					if !got.Complete || got.ScannedLines != window || got.WindowLines != window ||
						got.WindowStart == nil || *got.WindowStart != int64(start) ||
						got.WindowEnd == nil || *got.WindowEnd != int64(len(data)) ||
						got.WarningErrorLines != 2 || got.Unclassified != 1 {
						t.Fatalf("physical recent window: %+v", got)
					}
					for _, count := range got.Counts {
						if count.Site == "campaign.destroy.missing_provider_instance_id" && (count.Subject != "wi2" || count.Count != 1) {
							t.Fatalf("included an excluded physical line: %+v", count)
						}
					}
					if err := got.Validate(); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

func TestCensusRetainsInitialBoundaryAndDetectsSourceChanges(t *testing.T) {
	for _, mutation := range []string{"append", "replace", "truncate"} {
		t.Run(mutation, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "daemon.log")
			original := `{"level":"WARN","msg":"` + censusProviderMessage + `","instance":"wi1"}` + "\n"
			if err := os.WriteFile(path, []byte(original), 0o600); err != nil {
				t.Fatal(err)
			}
			file, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			before, err := file.Stat()
			if err != nil {
				t.Fatal(err)
			}
			out := newCensus(path, 10, time.Now().UTC())
			switch mutation {
			case "append":
				writer, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
				if err != nil {
					t.Fatal(err)
				}
				_, writeErr := writer.WriteString(`{"level":"ERROR","msg":"appended outside snapshot"}` + "\n")
				closeErr := writer.Close()
				if writeErr != nil || closeErr != nil {
					t.Fatalf("append: %v; close: %v", writeErr, closeErr)
				}
			case "replace":
				if err := os.Rename(path, path+".original"); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(`{"level":"ERROR","msg":"replacement"}`+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "truncate":
				if err := os.Truncate(path, 0); err != nil {
					t.Fatal(err)
				}
			}
			got, err := readCensusSnapshot(t.Context(), file, before, out)
			if got.Complete || got.SourceSize == nil || *got.SourceSize != int64(len(original)) || got.Diagnostic == "" {
				t.Fatalf("changed source reported as complete: %+v", got)
			}
			if mutation == "truncate" {
				if err == nil || got.ScannedLines != 0 {
					t.Fatalf("truncated snapshot: %+v, %v", got, err)
				}
			} else if err != nil || got.WarningErrorLines != 1 || len(got.Counts) != 1 || got.Counts[0].Subject != "wi1" {
				t.Fatalf("read bytes outside original open-file snapshot: %+v, %v", got, err)
			}
			if err := got.Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCensusFutureAgeUnknownAndLongLinesBounded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "daemon.log")
	data := strings.Repeat("x", censusMaxLine+100) + "\n" + `{"level":"WARN","msg":"other warning"}` + "\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(time.Hour)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatal(err)
	}
	got, err := ReadCensus(t.Context(), path, 1)
	if err != nil || !got.Complete || got.WarningErrorLines != 1 || got.SourceAgeSeconds != nil || got.SourceModified == nil {
		t.Fatalf("future source age or excluded long line: %+v, %v", got, err)
	}
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
	got, err = ReadCensus(t.Context(), path, 2)
	if err == nil || got.Complete || got.Malformed != 1 || got.Diagnostic == "" {
		t.Fatalf("selected oversized line was hidden: %+v, %v", got, err)
	}
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, window := range []int{0, -1, censusMaxWindow + 1} {
		if _, err := ReadCensus(t.Context(), path, window); err == nil {
			t.Fatalf("unbounded window accepted: %d", window)
		}
	}
}

func TestCensusNativeWritersAndSubjectPrivacy(t *testing.T) {
	originalLogger, originalLevel := slog.Default(), GetLevel()
	t.Cleanup(func() { slog.SetDefault(originalLogger); SetLevel(originalLevel) })
	SetLevel(slog.LevelDebug)
	for _, mode := range []string{"text", "json"} {
		t.Run(mode, func(t *testing.T) {
			var source bytes.Buffer
			logger := Setup(&source, mode)
			logger.Warn(censusProviderMessage, "instance", "wi7", "error", "private-token\nquoted=\"value\"")
			logger.Warn("poll edge inbox: SignatureDoesNotMatch host=forged-token")
			logger.Warn(censusTelemetryMessage, "job_id", int64(9007199254740993), "error", "private-token")
			logger.Warn(censusHostMessage, "unreachable", []string{"host-alpha"}, "slow", []string{"host-beta"})
			logger.Warn(censusFinalizeMessage, "component", "sync", "error", "private-token")
			source.WriteString("warning: poll edge inbox: SignatureDoesNotMatch host=forged-token source=private-token\n")
			source.WriteString("warning: daemon host sync exceeded 35s; state remains unknown\n")
			source.WriteString("warning: read autopilot wake state: wake job projection: context deadline exceeded\n")
			path := filepath.Join(t.TempDir(), "daemon.log")
			if err := os.WriteFile(path, source.Bytes(), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := ReadCensus(context.Background(), path, 20)
			if err != nil || !got.Complete || got.WarningErrorLines != 8 || got.Unclassified != 0 {
				t.Fatalf("native %s output: %+v, %v", mode, got, err)
			}
			groups := map[censusKey]CensusCount{}
			for _, count := range got.Counts {
				groups[censusKey{count.Site, count.Subject}] = count
				if mode == "text" && (count.First != nil || count.Last != nil) {
					t.Fatalf("zone-less native text invented an absolute time: %+v", count)
				}
			}
			if groups[censusKey{"campaign.destroy.missing_provider_instance_id", "wi7"}].Count != 1 ||
				groups[censusKey{"edge.inbox.signature_does_not_match", "unknown"}].Count != 2 ||
				groups[censusKey{"sync.host_telemetry.failed", "9007199254740993"}].Count != 1 ||
				groups[censusKey{"daemon.host_sync.state_unknown", "unknown"}].Count != 2 ||
				groups[censusKey{"daemon.wake_job_projection.deadline", "unknown"}].Count != 1 ||
				groups[censusKey{"sync.finalize_stuck_jobs.failed", "unknown"}].Count != 1 {
				t.Fatalf("native identities or prose isolation: %+v", got.Counts)
			}
			encoded, err := json.Marshal(got)
			if err != nil {
				t.Fatal(err)
			}
			for _, secret := range []string{"private-token", "forged-token", "quoted="} {
				if bytes.Contains(encoded, []byte(secret)) {
					t.Fatalf("census leaked raw log content: %s", encoded)
				}
			}
			if err := got.Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCensusDefaultHandlerAndMalformedQuotes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "daemon.log")
	data := "2026/11/01 01:02:03 WARN " + censusProviderMessage + " component=reconcile instance=wi9\n" +
		"2026/11/01 01:02:04 WARN " + censusPrepareProviderID + " component=reconcile instance=wi10 reason=dispatch-evidence\n" +
		"2026/11/01 01:02:05 WARN " + censusPrepareProviderClient + " component=reconcile instance=wi11 reason=client-unavailable\n" +
		"time=2026-11-01T00:00:00Z level=WARN msg=\"unterminated\n" +
		"[12:34:56] ordinary daemon information\n" +
		"warning: poll edge inbox: SignatureDoesNotMatch host=forged-token\n" +
		"time=2026-11-01T00:00:00Z level=WARN+2 msg=\"other warning\"\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadCensus(t.Context(), path, 10)
	if err != nil || got.Complete || got.Malformed != 1 || got.WarningErrorLines != 5 || got.Unclassified != 1 {
		t.Fatalf("native default formatting or malformed quotes: %+v, %v", got, err)
	}
	classified := map[censusKey]bool{}
	for _, count := range got.Counts {
		if count.Site == SiteCampaignMissingProviderID && count.Subject == "wi9" && (count.First != nil || count.Last != nil) {
			t.Fatalf("default-handler identity/time: %+v", count)
		}
		classified[censusKey{count.Site, count.Subject}] = true
		if count.Site == "edge.inbox.signature_does_not_match" && count.Subject != "unknown" {
			t.Fatalf("prose became structured identity: %+v", count)
		}
	}
	if !classified[censusKey{SiteCampaignMissingProviderID, "wi10"}] || !classified[censusKey{SiteCampaignMissingProviderClient, "wi11"}] {
		t.Fatalf("default-handler deferral classification: %+v", classified)
	}
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
}
