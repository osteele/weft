package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

func TestRetainedPublication_FinalReportFailureKeepsManifestFence(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fakes := installRetainedPublicationFakes(t)
	const scope = "test-finalize-custody"
	const jobID, runID = int64(920003), int64(810003)
	const rel = ".agent-execution/offload/result.json"
	workDir := t.TempDir()
	attempt := newRetainedAttempt(t, jobID, runID, workDir, rel, "original attempt")
	dir := publicationDescriptorDir(scope)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	collision := filepath.Join(dir, "retained")
	if err := os.WriteFile(collision, []byte("collision"), 0o600); err != nil {
		t.Fatal(err)
	}
	reportKey := r2keys.JobAttemptPublicationReport(jobID, runID)
	fakes.setFailPut(func(key, content string) error {
		if key != reportKey {
			return nil
		}
		var report runner.PublicationReport
		if err := json.Unmarshal([]byte(content), &report); err != nil {
			return err
		}
		if report.Facets.DrainState == runner.PublicationReady {
			return errors.New("ready report unavailable")
		}
		return nil
	})
	m := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	defer m.Close()
	m.StartPostJobWork(context.Background(), attempt.pw)
	m.Barrier()
	if uploads := fakes.uploadsSnapshot(); len(uploads) != 1 || uploads[0].content != "original attempt" {
		t.Fatalf("payload did not commit before the report failure: %+v", uploads)
	}
	d := readRetainedDescriptor(t, scope, jobID, runID)
	if d.CustodyDir != "" || d.Stage != publicationFinalize {
		t.Fatalf("expected finalization parked without immutable manifest custody: %+v", d)
	}
	m.mu.Lock()
	fences := m.pendingUploadsByWorkdir[workDir]
	m.mu.Unlock()
	if fences != 1 {
		t.Fatalf("reuse fences = %d; finalization still needs the mutable artifact manifest", fences)
	}

	if err := os.Remove(collision); err != nil {
		t.Fatal(err)
	}
	fakes.setFailPut(nil)
	m.StartPostJobWork(context.Background(), attempt.pw)
	m.Barrier()
	waitForWorkdirRelease(t, m, workDir)
	report := fakes.lastReport(t, jobID, runID)
	if report.Facets.DrainState != runner.PublicationReady || len(report.Artifacts) != 1 || report.Artifacts[0].Path != rel {
		t.Fatalf("final report lost the original declaration: %+v", report)
	}
	if len(fakes.uploadsSnapshot()) != 1 {
		t.Fatal("finalization retried an already committed payload")
	}
	if _, exists := tryReadRetainedDescriptor(t, scope, jobID, runID); exists {
		t.Fatal("successful finalization retained its descriptor")
	}
}

// wb205 review: rental-style construction must not park failed publication
// passes. A rental's descriptors and custody die at self-destruction, so a
// parked chain would strand consumers on pending forever while the retained
// bytes burn. With the general policy an injected upload failure finalizes as
// an explicit terminal failed publication, releases the same-workdir
// admission and the attempt's sources, and leaves no parked descriptor,
// custody, or retained bytes. A later successful attempt publishes ready
// exactly as before; the inventory retention tests are the contrasting
// policy coverage.
func TestRetainedPublication_RentalPolicyFinalizesFailureTerminalWithoutRetention(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)
	fakes.failUploads.Store(true)

	const jobID, runID = int64(930001), int64(710001)
	const rel = ".agent-execution/offload/rental-failure.json"
	const scope = "test-rental-policy"
	workDir := t.TempDir()
	attempt := newRetainedAttempt(t, jobID, runID, workDir, rel, "attempt bytes")

	state := &publicationState{}
	// Rental-style construction: the scope names a durable descriptor
	// directory (an instance-N rental), but the explicit policy declines
	// retention of incomplete publication.
	m := newBGWorkManagerForScope(nil, true, 1, 4, state, scope, false)
	defer m.Close()
	m.StartPostJobWork(context.Background(), attempt.pw)
	m.Barrier()

	report := fakes.lastReport(t, jobID, runID)
	if report.Facets.DrainState != runner.PublicationFailed || report.Facets.DrainCompletedAtUnix == nil ||
		report.Facets.RequiredArtifactsState != runner.PublicationFailed {
		t.Fatalf("facets = %+v; a rental failed pass must be terminal failed, not pending", report.Facets)
	}
	if len(report.Artifacts) != 1 || report.Artifacts[0].State != runner.PublicationFailed {
		t.Fatalf("artifacts = %+v; without the retention policy the failed transfer must not be rewritten to pending", report.Artifacts)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("rental policy parked a publication descriptor that dies with the instance")
	}
	if _, err := os.Stat(m.custodyPathFor(jobID, runID)); !os.IsNotExist(err) {
		t.Fatalf("rental policy retained custody (stat err=%v)", err)
	}
	if got := state.get().RetainedBytes; got != nil && *got > 0 {
		t.Fatalf("retained bytes = %v; a terminal rental failure must release its sources", got)
	}
	if err := m.WaitForUploadsInWorkdir(workDir); err != nil {
		t.Fatalf("workdir admission refused after a terminal rental failure: %v", err)
	}
	if workdirFenceRegistered(m, workDir) {
		t.Fatal("same-workdir fence survived a terminal rental failure")
	}
	if _, err := os.Stat(attempt.logSnapshot); !os.IsNotExist(err) {
		t.Fatalf("rental failure kept its log snapshot (stat err=%v)", err)
	}

	// Successful publication is unchanged by the policy.
	fakes.failUploads.Store(false)
	const okJob, okRun = int64(930002), int64(710002)
	okAttempt := newRetainedAttempt(t, okJob, okRun, t.TempDir(), rel, "good bytes")
	before := len(fakes.uploadsSnapshot())
	if !m.StartPostJobWork(context.Background(), okAttempt.pw) {
		t.Fatal("successful publication was not admitted")
	}
	m.Barrier()
	uploads := fakes.uploadsSnapshot()[before:]
	if len(uploads) != 1 || uploads[0].content != "good bytes" {
		t.Fatalf("uploads = %+v; want only the successful attempt's payload", uploads)
	}
	final := fakes.lastReport(t, okJob, okRun)
	if final.Facets.DrainState != runner.PublicationReady || final.Facets.RequiredArtifactsState != runner.PublicationReady {
		t.Fatalf("successful facets = %+v; want ready", final.Facets)
	}
}
