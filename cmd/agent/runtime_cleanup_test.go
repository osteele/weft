package main

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

// These tests drive the real post-publication release path (the staged
// publication chain through finalizePostJobWork into
// releasePublicationSources, descriptor recovery, and custody parking)
// against synthetic private fixtures under an isolated HOME. Only the network
// edges are replaced (installRetainedPublicationFakes). Runtime roots are
// admitted through runner.PrepareRuntimeGeneration, the fence the runner's
// source preparation uses.

const cleanupFixtureRel = ".agent-execution/offload/timeout-statistics.json"

type ownedCleanupAttempt struct {
	retainedAttempt
	cleanupDir string
	// external is a file outside the owned tree that the tree links to,
	// standing in for an original working checkout.
	external string
}

// restoreRemovable makes every directory under dir owner-writable before the
// test's temporary directories are removed.
func restoreRemovable(t *testing.T, dir string) {
	t.Helper()
	t.Cleanup(func() {
		_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = os.Chmod(p, 0o700)
			}
			return nil
		})
	})
}

// writeRestrictiveRuntimeDirs lays out the wb257 failure class beside the
// attempt's working directory: nested 0500 (project) and 0555
// (agent-execution) directories with no owner write.
func writeRestrictiveRuntimeDirs(source, label string) error {
	for _, d := range []struct {
		name string
		mode os.FileMode
	}{{"project", 0o500}, {"agent-execution", 0o555}} {
		nested := filepath.Join(source, d.name, "nested")
		if err := os.MkdirAll(nested, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(nested, "state"), []byte(label), 0o600); err != nil {
			return err
		}
		if err := os.Chmod(nested, d.mode); err != nil {
			return err
		}
		if err := os.Chmod(filepath.Join(source, d.name), d.mode); err != nil {
			return err
		}
	}
	return nil
}

func assertRestrictiveDirsIntact(t *testing.T, root, label string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, "source", "project", "nested", "state"))
	if err != nil || string(data) != label {
		t.Fatalf("preserved runtime tree %s changed: %q, %v", root, data, err)
	}
	if info, err := os.Lstat(filepath.Join(root, "source", "project")); err != nil || info.Mode().Perm() != 0o500 {
		t.Fatalf("preserved restrictive directory mode changed: %v, %v", info, err)
	}
}

// newOwnedCleanupAttempt prepares one publication-complete attempt whose
// runtime sources live in the job-scoped root, admitted to this attempt's
// generation by source preparation, with the restrictive directories observed
// in wb257 and a link to an outside file.
func newOwnedCleanupAttempt(t *testing.T, jobID, runID int64) ownedCleanupAttempt {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	restoreRemovable(t, home)
	cleanupDir := runner.PerJobRuntimeRoot(jobID)
	workDir := filepath.Join(cleanupDir, "source", "studio")
	external := filepath.Join(t.TempDir(), "original", "kept.txt")
	if err := os.MkdirAll(filepath.Dir(external), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(external, []byte("original checkout"), 0o444); err != nil {
		t.Fatal(err)
	}
	var attempt retainedAttempt
	if err := runner.PrepareRuntimeGeneration(jobID, runID, func() error {
		attempt = newRetainedAttempt(t, jobID, runID, workDir, cleanupFixtureRel, "attempt bytes")
		if err := os.Symlink(external, filepath.Join(workDir, "external-link")); err != nil {
			return err
		}
		return writeRestrictiveRuntimeDirs(filepath.Join(cleanupDir, "source"), "attempt")
	}); err != nil {
		t.Fatal(err)
	}
	attempt.pw.cleanupDir = cleanupDir
	return ownedCleanupAttempt{retainedAttempt: attempt, cleanupDir: cleanupDir, external: external}
}

func assertExternalOriginalUnchanged(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o444 {
		t.Fatalf("external original changed mode: %v, %v", info, err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "original checkout" {
		t.Fatalf("external original changed: %q, %v", data, err)
	}
}

func assertTreeGone(t *testing.T, root string) {
	t.Helper()
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("runtime root %s still present (lstat err=%v)", root, err)
	}
}

func assertCleanupDebt(t *testing.T, scope string, jobID, runID int64) publicationDescriptor {
	t.Helper()
	d := readRetainedDescriptor(t, scope, jobID, runID)
	if !d.CleanupPending || d.CleanupAttempts < 1 || d.RetainedReason == "" || d.Stage != publicationFinalize {
		t.Fatalf("descriptor = cleanup_pending=%v attempts=%d reason=%q stage=%s; want a durable cleanup-only debt",
			d.CleanupPending, d.CleanupAttempts, d.RetainedReason, d.Stage)
	}
	return d
}

func assertPublicationReady(t *testing.T, fakes *retainedPublicationFakes, jobID, runID int64) {
	t.Helper()
	report := fakes.lastReport(t, jobID, runID)
	if report.Facets.DrainState != runner.PublicationReady ||
		report.Facets.RequiredArtifactsState != runner.PublicationReady {
		t.Fatalf("publication facets = %+v; durable publication must stay ready", report.Facets)
	}
	wantKey := r2keys.JobAttemptOutputsPrefix(jobID, runID) + cleanupFixtureRel
	uploads := fakes.uploadsSnapshot()
	if len(uploads) != 1 || uploads[0].dest != wantKey || uploads[0].content != "attempt bytes" {
		t.Fatalf("uploads = %+v; want exactly one durable artifact at %q with identical bytes", uploads, wantKey)
	}
}

// A publication-complete attempt removes its own generation, including the
// nested 0500 and 0555 directories that stop a plain RemoveAll, while the
// published artifact keeps its identical bytes and readiness and the
// external original behind a symlink is untouched.
func TestReleasePublicationSourcesRemovesRestrictiveGenerationAndPreservesArtifact(t *testing.T) {
	const jobID, runID = int64(911257), int64(46701)
	attempt := newOwnedCleanupAttempt(t, jobID, runID)
	fakes := installRetainedPublicationFakes(t)

	m := newBGWorkManagerForScope(nil, true, 1, 4, nil, "test-owned-cleanup", true)
	if !m.StartPostJobWork(context.Background(), attempt.pw) {
		t.Fatal("publication chain was not admitted")
	}
	m.Barrier()
	waitForWorkdirRelease(t, m, attempt.workDir)
	m.Close()

	assertTreeGone(t, attempt.cleanupDir)
	assertPublicationReady(t, fakes, jobID, runID)
	assertExternalOriginalUnchanged(t, attempt.external)
	if _, ok := tryReadRetainedDescriptor(t, "test-owned-cleanup", jobID, runID); ok {
		t.Fatal("descriptor survived durable publication and cleanup")
	}
	if _, ok, err := runner.ReadRuntimeGeneration(jobID); ok || err != nil {
		t.Fatalf("generation record survived the removal: ok=%v err=%v", ok, err)
	}
}

// A removal that empties the tree but cannot unlink the root (the jobs
// directory refuses writes) becomes a durable cleanup-only debt. Committed
// publication is not rewound, re-uploaded or republished; the debt survives
// a restart, which retries the same generation once the blocker is gone.
// Nothing beside the runtime root in the jobs directory is touched.
func TestCleanupDebtSurvivesRestartAndRetriesWithoutRepublishing(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the permission-based cleanup failure needs a non-root tester")
	}
	const jobID, runID = int64(911258), int64(46702)
	attempt := newOwnedCleanupAttempt(t, jobID, runID)
	fakes := installRetainedPublicationFakes(t)

	jobsDir := filepath.Dir(attempt.cleanupDir)
	sibling := filepath.Join(jobsDir, "unrelated.txt")
	if err := os.WriteFile(sibling, []byte("unrelated"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(jobsDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(jobsDir, 0o755) })

	const scope = "test-cleanup-debt"
	m1 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m1.StartPostJobWork(context.Background(), attempt.pw)
	m1.Barrier()

	if _, err := os.Lstat(attempt.cleanupDir); err != nil {
		t.Fatalf("root vanished although its unlink was denied: %v", err)
	}
	assertCleanupDebt(t, scope, jobID, runID)
	assertPublicationReady(t, fakes, jobID, runID)
	assertWorkdirFenceHeld(t, m1, attempt.workDir, 100*time.Millisecond)
	if gen, ok, err := runner.ReadRuntimeGeneration(jobID); err != nil || !ok || gen.Owner.RunID != runID {
		t.Fatalf("generation identity lost after a partial removal: %+v ok=%v err=%v", gen, ok, err)
	}
	if info, err := os.Stat(jobsDir); err != nil || info.Mode().Perm() != 0o555 {
		t.Fatalf("cleanup changed the jobs directory outside the owned tree: %v, %v", info, err)
	}
	m1.Close()

	beforeResults := fakes.results()
	beforeReports := len(fakes.putsFor(r2keys.JobAttemptPublicationReport(jobID, runID)))
	beforeMarkers := len(fakes.putsFor(r2keys.JobAttemptComplete(jobID, runID)))
	if err := os.Chmod(jobsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	m2 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m2.Barrier()
	waitForWorkdirRelease(t, m2, attempt.workDir)
	m2.Close()

	assertTreeGone(t, attempt.cleanupDir)
	assertPublicationReady(t, fakes, jobID, runID)
	if got := fakes.results(); got != beforeResults {
		t.Fatalf("restart re-uploaded diagnostic results (%d -> %d)", beforeResults, got)
	}
	if got := len(fakes.putsFor(r2keys.JobAttemptPublicationReport(jobID, runID))); got != beforeReports {
		t.Fatalf("restart republished the ready report (%d -> %d)", beforeReports, got)
	}
	if got := len(fakes.putsFor(r2keys.JobAttemptComplete(jobID, runID))); got != beforeMarkers {
		t.Fatalf("restart rewrote the completion marker (%d -> %d)", beforeMarkers, got)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("cleanup debt descriptor survived a resolved cleanup")
	}
	if data, err := os.ReadFile(sibling); err != nil || string(data) != "unrelated" {
		t.Fatalf("unrelated jobs-directory entry changed: %q, %v", data, err)
	}
	assertExternalOriginalUnchanged(t, attempt.external)
}

func TestCleanupDebtRecoveryPreservesCommittedFailedPublication(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the permission-based cleanup failure needs a non-root tester")
	}
	const jobID, runID = int64(911262), int64(46706)
	const scope = "test-failed-publication-cleanup-debt"
	attempt := newOwnedCleanupAttempt(t, jobID, runID)
	fakes := installRetainedPublicationFakes(t)
	if err := artifacts.WriteManifestFile(runner.ExpandTilde(artifacts.RemoteManifestPath(jobID)), artifacts.Manifest{
		JobID: jobID, Artifacts: []artifacts.ArtifactSpec{{Name: "missing", Path: "never-produced.json"}},
	}); err != nil {
		t.Fatal(err)
	}
	jobsDir := filepath.Dir(attempt.cleanupDir)
	if err := os.Chmod(jobsDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(jobsDir, 0o755) })

	m1 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m1.StartPostJobWork(context.Background(), attempt.pw)
	m1.Barrier()
	debt := assertCleanupDebt(t, scope, jobID, runID)
	if debt.ArtifactResult.Status == runner.UploadStatusOK {
		t.Fatal("missing declaration did not produce a failed artifact transfer")
	}
	report := fakes.lastReport(t, jobID, runID)
	if report.Facets.RequiredArtifactsState != runner.PublicationFailed ||
		report.Facets.DrainState != runner.PublicationFailed {
		t.Fatalf("publication = %+v; want committed terminal failure", report.Facets)
	}
	m1.Close()
	beforeResults := fakes.results()
	beforeReports := len(fakes.putsFor(r2keys.JobAttemptPublicationReport(jobID, runID)))
	beforeMarkers := len(fakes.putsFor(r2keys.JobAttemptComplete(jobID, runID)))
	if err := os.Chmod(jobsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	m2 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m2.Barrier()
	waitForWorkdirRelease(t, m2, attempt.workDir)
	m2.Close()
	assertTreeGone(t, attempt.cleanupDir)
	if got := fakes.results(); got != beforeResults {
		t.Fatalf("cleanup restart repeated diagnostics (%d -> %d)", beforeResults, got)
	}
	if got := len(fakes.putsFor(r2keys.JobAttemptPublicationReport(jobID, runID))); got != beforeReports {
		t.Fatalf("cleanup restart rewrote committed failed publication (%d -> %d)", beforeReports, got)
	}
	if got := len(fakes.putsFor(r2keys.JobAttemptComplete(jobID, runID))); got != beforeMarkers {
		t.Fatalf("cleanup restart rewrote completion (%d -> %d)", beforeMarkers, got)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("resolved cleanup debt survived restart")
	}
	assertExternalOriginalUnchanged(t, attempt.external)
}

// An older attempt's publication cannot remove a newer attempt's tree,
// whether the successor re-prepared the same root directory (same inode)
// through source preparation, or the root was replaced while the old one
// stays allocated under another name. The refusal is a durable debt with a
// reason; the old attempt's own publication still committed.
func TestCleanupFencesNewerGenerationAtSharedRoot(t *testing.T) {
	for _, mode := range []string{"successor-shares-inode", "replacement-renamed-aside"} {
		t.Run(mode, func(t *testing.T) {
			const jobID, runID = int64(911259), int64(46703)
			attempt := newOwnedCleanupAttempt(t, jobID, runID)
			fakes := installRetainedPublicationFakes(t)
			before, err := os.Lstat(attempt.cleanupDir)
			if err != nil {
				t.Fatal(err)
			}
			preserved := attempt.cleanupDir
			switch mode {
			case "successor-shares-inode":
				// The successor's source preparation replaces the old
				// generation in place, reusing the same root directory. Its
				// tree carries the declared output path too, so the old
				// chain still publishes; what matters is that the old chain's
				// release cannot remove the successor's generation.
				if err := runner.PrepareRuntimeGeneration(jobID, runID+1, func() error {
					writeRetainedFile(t, filepath.Join(attempt.workDir, filepath.FromSlash(cleanupFixtureRel)), "attempt bytes", attempt.outputMtime)
					return writeRestrictiveRuntimeDirs(filepath.Join(attempt.cleanupDir, "source"), "successor")
				}); err != nil {
					t.Fatal(err)
				}
				after, err := os.Lstat(attempt.cleanupDir)
				if err != nil || !os.SameFile(before, after) {
					t.Fatalf("successor did not reuse the shared root directory: %v", err)
				}
			case "replacement-renamed-aside":
				aside := attempt.cleanupDir + ".aside"
				if err := os.Rename(attempt.cleanupDir, aside); err != nil {
					t.Fatal(err)
				}
				writeRetainedFile(t, filepath.Join(attempt.workDir, filepath.FromSlash(cleanupFixtureRel)), "attempt bytes", attempt.outputMtime)
				if err := writeRestrictiveRuntimeDirs(filepath.Join(attempt.cleanupDir, "source"), "successor"); err != nil {
					t.Fatal(err)
				}
				defer assertRestrictiveDirsIntact(t, aside, "attempt")
			}

			const scope = "test-cleanup-fence"
			m := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
			m.StartPostJobWork(context.Background(), attempt.pw)
			m.Barrier()
			m.Close()

			assertRestrictiveDirsIntact(t, preserved, "successor")
			assertCleanupDebt(t, scope, jobID, runID)
			if got := len(fakes.uploadsSnapshot()); got != 1 {
				t.Fatalf("uploads = %d; the fenced chain must still publish its own bytes", got)
			}
		})
	}
}

// Missing or malformed generation ownership never authorizes deletion: the
// tree is preserved and the reason stays durably represented while the
// attempt's own publication completes.
func TestCleanupPreservesRuntimeTreeWithUnknownGeneration(t *testing.T) {
	for _, mode := range []string{"legacy-without-record", "malformed-record"} {
		t.Run(mode, func(t *testing.T) {
			const jobID, runID = int64(911260), int64(46704)
			attempt := newOwnedCleanupAttempt(t, jobID, runID)
			fakes := installRetainedPublicationFakes(t)
			record := filepath.Join(filepath.Dir(attempt.cleanupDir), "."+strconv.FormatInt(jobID, 10)+".runtime-generation")
			content := []byte(`{"version":1,`)
			if mode == "legacy-without-record" {
				content = nil
			}
			if err := os.WriteFile(record, content, 0o600); err != nil {
				t.Fatal(err)
			}

			const scope = "test-unknown-cleanup"
			m := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
			m.StartPostJobWork(context.Background(), attempt.pw)
			m.Barrier()
			m.Close()

			assertRestrictiveDirsIntact(t, attempt.cleanupDir, "attempt")
			assertCleanupDebt(t, scope, jobID, runID)
			assertPublicationReady(t, fakes, jobID, runID)
		})
	}
}

// A parked publication releases its runtime generation once custody is
// durable. When that release fails partway, the descriptor keeps naming the
// generation, and the release after the replayed publication commits removes
// exactly that generation.
func TestCustodyReleaseFailureKeepsGenerationForFinalRelease(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the permission-based cleanup failure needs a non-root tester")
	}
	const jobID, runID = int64(911262), int64(46706)
	attempt := newOwnedCleanupAttempt(t, jobID, runID)
	fakes := installRetainedPublicationFakes(t)
	fakes.failUploads.Store(true)
	jobsDir := filepath.Dir(attempt.cleanupDir)
	if err := os.Chmod(jobsDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(jobsDir, 0o755) })

	const scope = "test-custody-release"
	m1 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m1.StartPostJobWork(context.Background(), attempt.pw)
	m1.Barrier()
	m1.Close()

	d := readRetainedDescriptor(t, scope, jobID, runID)
	if d.CustodyDir == "" || d.CleanupDir != attempt.cleanupDir {
		t.Fatalf("descriptor custody=%q cleanup=%q; a failed release must keep naming the generation %q",
			d.CustodyDir, d.CleanupDir, attempt.cleanupDir)
	}
	if _, err := os.Lstat(attempt.cleanupDir); err != nil {
		t.Fatalf("root vanished although its unlink was denied: %v", err)
	}

	if err := os.Chmod(jobsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	fakes.failUploads.Store(false)
	m2 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m2.Barrier()
	m2.Close()

	assertTreeGone(t, attempt.cleanupDir)
	final := fakes.lastReport(t, jobID, runID)
	if final.Facets.DrainState != runner.PublicationReady {
		t.Fatalf("final facets = %+v; want ready", final.Facets)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("descriptor survived durable publication and generation release")
	}
}
