package cmd

import (
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/logcache"
)

// TestJobProgressSummaryIgnoresEscapedReceiptHistory is the wb249 regression
// at the `weft log` footer boundary: the progress summary must be built only
// from the current job's own progress events. A historical "Progress:" string
// embedded (with escaped line breaks) in an echoed JSON receipt is transcript
// content, not current progress, and must never be rendered as the job's
// progress; the job's real event earlier in the stream stays authoritative.
func TestJobProgressSummaryIgnoresEscapedReceiptHistory(t *testing.T) {
	database := db.SetupTestDB(t)
	const jobID int64 = 4249
	t.Cleanup(func() { _ = logcache.Delete(jobID) })

	job := &db.Job{ID: jobID, Status: db.StatusRunning}

	// A validation job that printed existing evidence receipts through
	// `python3 -m json.tool` and then failed: it performed no group scoring.
	receiptOnly := "python3 -m json.tool evidence.json\n" +
		`{"stdout": "old unittest validation stdout\nProgress: 2/2 (100%) groups scored -- mW @ gW8.\n[RESULT] plan rejected"}` + "\n" +
		"research-spec check: unsupported behavioral plan command\n"
	if err := logcache.Write(jobID, receiptOnly); err != nil {
		t.Fatalf("write cached log: %v", err)
	}
	if got := jobProgressSummary(database, job); got != "" {
		t.Fatalf("historical receipt text rendered as current progress: %q", got)
	}

	// A compact receipt has no escaped line break to delimit its string
	// value, but it remains a document rather than a current event.
	if err := logcache.Write(jobID, `{"stdout":"Progress: 2/2 (100%) groups scored"}`+"\n"); err != nil {
		t.Fatalf("write compact receipt: %v", err)
	}
	if got := jobProgressSummary(database, job); got != "" {
		t.Fatalf("compact historical receipt rendered as current progress: %q", got)
	}

	// The current job's own event outranks later embedded history.
	withCurrentEvent := receiptOnly +
		"Progress: 3/10\n" +
		`{"stdout": "\nProgress: 2/2 (100%) groups scored\n"}`
	if err := logcache.Write(jobID, withCurrentEvent); err != nil {
		t.Fatalf("write cached log: %v", err)
	}
	got := jobProgressSummary(database, job)
	if !strings.HasPrefix(got, "3/10") || strings.Contains(got, "2/2") {
		t.Fatalf("summary = %q, want the current 3/10 event without the embedded 2/2 history", got)
	}
}
