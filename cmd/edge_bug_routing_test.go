package cmd

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/edge"
)

func setupIssuesBugTrackerConfig(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	restore := config.SetConfigPathsForTesting(filepath.Join(dir, "config.toml"), filepath.Join(dir, "config.yaml"))
	t.Cleanup(restore)
	if err := config.SetBugTrackerSetting(config.BugTrackerIssues); err != nil {
		t.Fatalf("SetBugTrackerSetting: %v", err)
	}
}

// Exercise the edge handler itself: calling currentBugTracker in isolation
// would not catch the handler bypassing it for the legacy local database.
func TestEdgeBugReportUsesConfiguredTracker(t *testing.T) {
	setupIssuesBugTrackerConfig(t)

	original := runIssuesCLI
	t.Cleanup(func() { runIssuesCLI = original })
	var calls [][]string
	runIssuesCLI = func(args ...string) error {
		calls = append(calls, append([]string(nil), args...))
		return nil
	}

	admission := &edge.Admission{
		Envelope: edge.Envelope{Nonce: "01TESTNONCEEDGEBUGROUTING0"},
		BugReport: &edge.WeftBugReportPayload{
			Action: edge.BugReportCreate, Title: "edge forwarded", Fingerprint: "edge.fp",
		},
	}
	ack, refusal, err := handleEdgeBugReport(edgeInboxDeps{HubHost: "hub-alpha"}, admission)
	if err != nil {
		t.Fatalf("handleEdgeBugReport(create): %v", err)
	}
	if refusal != nil {
		t.Fatalf("unexpected create refusal: %+v", refusal)
	}
	if !ack.Accepted || ack.Detail != "Reported: edge forwarded" {
		t.Fatalf("create acknowledgement = %+v, want accepted report without an invented tracker ID", ack)
	}
	if len(calls) != 1 || len(calls[0]) == 0 || calls[0][0] != "report" {
		t.Fatalf("create was not routed to issues report: %v", calls)
	}
	if !strings.Contains(strings.Join(calls[0], " "), "--fingerprint edge.fp") {
		t.Fatalf("fingerprint not forwarded to issues: %v", calls[0])
	}

	admission.BugReport = &edge.WeftBugReportPayload{
		Action: edge.BugReportNote, BugID: "wb123", Note: "more evidence",
	}
	ack, refusal, err = handleEdgeBugReport(edgeInboxDeps{HubHost: "hub-alpha"}, admission)
	if err != nil {
		t.Fatalf("handleEdgeBugReport(note): %v", err)
	}
	if refusal != nil || !ack.Accepted {
		t.Fatalf("unexpected note result: ack=%+v refusal=%+v", ack, refusal)
	}
	if len(calls) != 2 || len(calls[1]) != 3 || calls[1][0] != "note" || calls[1][1] != "wb123" || calls[1][2] != "more evidence" {
		t.Fatalf("note was not routed to issues: %v", calls)
	}
}
