package runner

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

// Runtime generations are exercised on synthetic private fixtures under an
// isolated HOME only.

// restoreRemovableOnCleanup makes every directory under dir owner-writable
// before the test's temporary directories are removed, so a tree a test
// deliberately preserved does not fail TempDir cleanup.
func restoreRemovableOnCleanup(t *testing.T, dir string) {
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

// writeRestrictiveRuntimeTree lays out the wb257 failure class under source:
// nested directories with owner read/execute but no owner write, 0500 under
// project and 0555 under agent-execution.
func writeRestrictiveRuntimeTree(source, label string) error {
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

func prepareRestrictiveGeneration(t *testing.T, jobID, runID int64, label string) string {
	t.Helper()
	root := PerJobRuntimeRoot(jobID)
	restoreRemovableOnCleanup(t, filepath.Dir(root))
	if err := PrepareRuntimeGeneration(jobID, runID, func() error {
		return writeRestrictiveRuntimeTree(filepath.Join(root, "source"), label)
	}); err != nil {
		t.Fatalf("prepare generation %d/%d: %v", jobID, runID, err)
	}
	return root
}

func assertRestrictiveTreeIntact(t *testing.T, root, label string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, "source", "project", "nested", "state"))
	if err != nil || string(data) != label {
		t.Fatalf("preserved tree content changed: %q, %v", data, err)
	}
	for _, c := range []struct {
		rel  string
		mode os.FileMode
	}{{"source/project", 0o500}, {"source/project/nested", 0o500}, {"source/agent-execution", 0o555}} {
		info, err := os.Lstat(filepath.Join(root, filepath.FromSlash(c.rel)))
		if err != nil || info.Mode().Perm() != c.mode {
			t.Fatalf("preserved %s mode changed: %v, %v", c.rel, info, err)
		}
	}
}

func rootInode(t *testing.T, root string) uint64 {
	t.Helper()
	info, err := os.Lstat(root)
	if err != nil {
		t.Fatal(err)
	}
	return info.Sys().(*syscall.Stat_t).Ino
}

// externalFixture is data outside the owned tree that the tree links to.
func externalFixture(t *testing.T) (file, dir string) {
	t.Helper()
	base := t.TempDir()
	restoreRemovableOnCleanup(t, base)
	file = filepath.Join(base, "kept.txt")
	if err := os.WriteFile(file, []byte("external"), 0o444); err != nil {
		t.Fatal(err)
	}
	dir = filepath.Join(base, "kept-dir")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "inner.txt"), []byte("inner"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	return file, dir
}

func assertExternalUnchanged(t *testing.T, file, dir string) {
	t.Helper()
	if data, err := os.ReadFile(file); err != nil || string(data) != "external" {
		t.Fatalf("external symlink target changed: %q, %v", data, err)
	}
	if info, err := os.Stat(file); err != nil || info.Mode().Perm() != 0o444 {
		t.Fatalf("external file mode changed: %v, %v", info, err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "inner.txt")); err != nil || string(data) != "inner" {
		t.Fatalf("external directory content changed: %q, %v", data, err)
	}
	if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o555 {
		t.Fatalf("external directory mode changed (a chmod followed a link): %v, %v", info, err)
	}
}

func TestRemoveRuntimeGenerationRemovesRestrictiveTreeWithoutFollowingLinks(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID, runID = int64(4257), int64(911)
	extFile, extDir := externalFixture(t)
	root := PerJobRuntimeRoot(jobID)
	restoreRemovableOnCleanup(t, filepath.Dir(root))
	if err := PrepareRuntimeGeneration(jobID, runID, func() error {
		source := filepath.Join(root, "source")
		if err := os.MkdirAll(filepath.Join(source, "project", "links"), 0o755); err != nil {
			return err
		}
		if err := os.Symlink(extFile, filepath.Join(source, "project", "links", "file-link")); err != nil {
			return err
		}
		if err := os.Symlink(extDir, filepath.Join(source, "project", "links", "dir-link")); err != nil {
			return err
		}
		if err := os.Chmod(filepath.Join(source, "project", "links"), 0o500); err != nil {
			return err
		}
		return writeRestrictiveRuntimeTree(source, "owned")
	}); err != nil {
		t.Fatal(err)
	}

	if err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: runID}); err != nil {
		t.Fatalf("owned generation cleanup failed: %v", err)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("owned runtime root survived cleanup: %v", err)
	}
	if _, ok, err := ReadRuntimeGeneration(jobID); ok || err != nil {
		t.Fatalf("generation record survived a confirmed removal: ok=%v err=%v", ok, err)
	}
	assertExternalUnchanged(t, extFile, extDir)
}

func TestRemoveRuntimeGenerationPreservesUnknownOwnership(t *testing.T) {
	const jobID, runID = int64(4258), int64(912)
	cases := map[string]func(t *testing.T) (root string, own AttemptOwnership){
		"legacy-tree-without-record": func(t *testing.T) (string, AttemptOwnership) {
			root := PerJobRuntimeRoot(jobID)
			restoreRemovableOnCleanup(t, filepath.Dir(root))
			if err := writeRestrictiveRuntimeTree(filepath.Join(root, "source"), "kept"); err != nil {
				t.Fatal(err)
			}
			return root, AttemptOwnership{JobID: jobID, RunID: runID}
		},
		"malformed-record": func(t *testing.T) (string, AttemptOwnership) {
			root := prepareRestrictiveGeneration(t, jobID, runID, "kept")
			record := filepath.Join(filepath.Dir(root), "."+strconv.FormatInt(jobID, 10)+runtimeFenceSuffix)
			if err := os.WriteFile(record, []byte(`{"version":1,"job_id":`), 0o600); err != nil {
				t.Fatal(err)
			}
			return root, AttemptOwnership{JobID: jobID, RunID: runID}
		},
		"prepared-without-run-id": func(t *testing.T) (string, AttemptOwnership) {
			return prepareRestrictiveGeneration(t, jobID, 0, "kept"), AttemptOwnership{JobID: jobID, RunID: runID}
		},
		"cleanup-without-run-id": func(t *testing.T) (string, AttemptOwnership) {
			return prepareRestrictiveGeneration(t, jobID, runID, "kept"), AttemptOwnership{JobID: jobID}
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			root, own := setup(t)
			err := RemoveRuntimeGeneration(root, own)
			if !errors.Is(err, ErrOwnershipUnknown) {
				t.Fatalf("cleanup error = %v, want ErrOwnershipUnknown", err)
			}
			assertRestrictiveTreeIntact(t, root, "kept")
		})
	}

	t.Run("outside-the-per-job-namespace", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		other := t.TempDir()
		restoreRemovableOnCleanup(t, other)
		if err := writeRestrictiveRuntimeTree(filepath.Join(other, "source"), "kept"); err != nil {
			t.Fatal(err)
		}
		if err := RemoveRuntimeGeneration(other, AttemptOwnership{JobID: jobID, RunID: runID}); !errors.Is(err, ErrOwnershipUnknown) {
			t.Fatalf("cleanup of a path outside the namespace = %v, want ErrOwnershipUnknown", err)
		}
		assertRestrictiveTreeIntact(t, other, "kept")
	})
	t.Run("symlinked-root", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		root := prepareRestrictiveGeneration(t, jobID, runID, "kept")
		elsewhere := filepath.Join(t.TempDir(), "elsewhere")
		restoreRemovableOnCleanup(t, filepath.Dir(elsewhere))
		if err := os.Rename(root, elsewhere); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(elsewhere, root); err != nil {
			t.Fatal(err)
		}
		if err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: runID}); err == nil {
			t.Fatal("cleanup followed a symlink at the runtime root")
		}
		assertRestrictiveTreeIntact(t, elsewhere, "kept")
	})
	t.Run("confirmed-absence", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		if err := RemoveRuntimeGeneration(PerJobRuntimeRoot(jobID), AttemptOwnership{JobID: jobID, RunID: runID}); err != nil {
			t.Fatalf("confirmed absence must be success, got %v", err)
		}
	})
}

// A successor admitted through the runner's real source preparation reuses
// the same per-job root directory (same inode). The older attempt's cleanup
// cannot tell the two apart by inode, and is fenced by the generation record.
func TestSuccessorSharingRootInodeSurvivesOlderCleanup(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	r.PostJobManager = &recordingPostJobManager{}
	const jobID, oldRun, newRun = int64(4259), int64(913), int64(914)
	root := prepareRestrictiveGeneration(t, jobID, oldRun, "old")
	oldInode := rootInode(t, root)

	r.EnsureSourceFromR2 = func(_ context.Context, _ int64, _ string, perJobDir string) error {
		return writeRestrictiveRuntimeTree(perJobDir, "successor")
	}
	if err := r.startJob(jobID, &opsqueue.CommandJob{
		ID: jobID, RunID: newRun, Dir: t.TempDir(), Cmd: "sleep 30",
		SourceR2Key: "sources/successor.tar.gz",
	}, nil); err != nil {
		t.Fatalf("successor admission: %v", err)
	}
	if got := rootInode(t, root); got != oldInode {
		t.Fatalf("successor root inode = %d, want the shared inode %d", got, oldInode)
	}

	err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: oldRun})
	if !errors.Is(err, ErrOwnershipMismatch) {
		t.Fatalf("older cleanup error = %v, want ErrOwnershipMismatch", err)
	}
	assertRestrictiveTreeIntact(t, root, "successor")
	gen, ok, err := ReadRuntimeGeneration(jobID)
	if err != nil || !ok || gen.Owner.RunID != newRun {
		t.Fatalf("generation = %+v ok=%v err=%v; want the successor's", gen, ok, err)
	}
}

// A non-cooperating replacement: the prepared root is renamed aside (its
// inode stays allocated) and a different directory takes its path. The
// recorded root identity no longer matches, so cleanup preserves both.
func TestRemoveRuntimeGenerationRefusesReplacedRoot(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID, runID = int64(4260), int64(915)
	root := prepareRestrictiveGeneration(t, jobID, runID, "old")
	aside := root + ".aside"
	if err := os.Rename(root, aside); err != nil {
		t.Fatal(err)
	}
	if err := writeRestrictiveRuntimeTree(filepath.Join(root, "source"), "replacement"); err != nil {
		t.Fatal(err)
	}
	err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: runID})
	if !errors.Is(err, ErrOwnershipMismatch) {
		t.Fatalf("cleanup of a replaced root = %v, want ErrOwnershipMismatch", err)
	}
	assertRestrictiveTreeIntact(t, root, "replacement")
	assertRestrictiveTreeIntact(t, aside, "old")
}

// The old attempt's cleanup is paused after validating its generation and
// before destroying anything. A successor admitted through the runner's real
// preparation path at that moment waits on the generation fence and is
// requeued; it never prepares the tree the cleanup is about to remove. Once
// the fence is released the successor is admitted, and a late retry of the
// old cleanup cannot claim it.
func TestCleanupPausedAtDestructionBoundaryFencesSuccessorAdmission(t *testing.T) {
	r, _ := initTestRunner(t)
	cleanupRunnerProcesses(t, r)
	r.PostJobManager = &recordingPostJobManager{}
	const jobID, oldRun, newRun = int64(4261), int64(916), int64(917)
	root := prepareRestrictiveGeneration(t, jobID, oldRun, "old")

	prevWait := runtimeFenceWait
	runtimeFenceWait = 100 * time.Millisecond
	t.Cleanup(func() { runtimeFenceWait = prevWait })
	r.EnsureSourceFromR2 = func(_ context.Context, _ int64, _ string, perJobDir string) error {
		return writeRestrictiveRuntimeTree(perJobDir, "successor")
	}
	successor := &opsqueue.CommandJob{
		ID: jobID, RunID: newRun, Dir: t.TempDir(), Cmd: "sleep 30",
		SourceR2Key: "sources/successor.tar.gz",
	}

	var pausedAdmission error
	paused := false
	runtimeCleanupValidated = func(int64) {
		paused = true
		pausedAdmission = r.startJob(jobID, successor, nil)
		if _, err := os.Lstat(filepath.Join(root, "source", "project", "nested", "state")); err != nil {
			t.Errorf("old generation changed while its cleanup was paused: %v", err)
		}
	}
	t.Cleanup(func() { runtimeCleanupValidated = nil })
	if err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: oldRun}); err != nil {
		t.Fatalf("old cleanup: %v", err)
	}
	runtimeCleanupValidated = nil
	if !paused {
		t.Fatal("cleanup never reached the destruction boundary")
	}
	if pausedAdmission != errRequeue {
		t.Fatalf("successor admission during the paused cleanup = %v, want a requeue behind the fence", pausedAdmission)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("old generation survived its cleanup: %v", err)
	}

	if err := r.startJob(jobID, successor, nil); err != nil {
		t.Fatalf("successor admission after the fence was released: %v", err)
	}
	err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: oldRun})
	if !errors.Is(err, ErrOwnershipMismatch) {
		t.Fatalf("late old cleanup = %v, want ErrOwnershipMismatch", err)
	}
	assertRestrictiveTreeIntact(t, root, "successor")
}

// A directory is swapped for a symlink to an outside restrictive directory
// between being classified and being opened. The removal refuses rather than
// following the link, changes nothing outside the tree, keeps the generation
// record, and a retry finishes the removal by unlinking the link.
func TestRemoveRuntimeGenerationRefusesSymlinkSubstitution(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID, runID = int64(4262), int64(918)
	extFile, extDir := externalFixture(t)
	root := prepareRestrictiveGeneration(t, jobID, runID, "owned")
	target := filepath.Join(root, "source", "project")

	// The adversary renames the classified directory aside (keeping its inode
	// allocated) and installs a symlink at its name. Renaming needs write
	// permission on the immediate parent and, on macOS, on the moved directory
	// itself (its ".." entry is rewritten), so the adversary grants those and
	// then restores the moved directory's restrictive mode. A fixture step that
	// fails is fatal: the test only means something if the swap happened.
	substituted := false
	var substituteErr error
	substitute := func() error {
		parent := filepath.Dir(target)
		pinfo, err := os.Lstat(parent)
		if err != nil {
			return err
		}
		if err := os.Chmod(parent, pinfo.Mode().Perm()|0o700); err != nil {
			return err
		}
		tinfo, err := os.Lstat(target)
		if err != nil {
			return err
		}
		if !tinfo.IsDir() {
			return errors.New("target is not a directory before substitution")
		}
		if err := os.Chmod(target, tinfo.Mode().Perm()|0o700); err != nil {
			return err
		}
		moved := target + ".moved"
		if err := os.Rename(target, moved); err != nil {
			return err
		}
		if err := os.Chmod(moved, tinfo.Mode().Perm()); err != nil {
			return err
		}
		if err := os.Symlink(extDir, target); err != nil {
			return err
		}
		if info, err := os.Lstat(target); err != nil || info.Mode().Type() != fs.ModeSymlink {
			return errors.New("substituted entry is not a symlink")
		}
		return nil
	}
	runtimeBeforeOpenDir = func(p string) {
		if p != target || substituted {
			return
		}
		substituted = true
		substituteErr = substitute()
	}
	t.Cleanup(func() { runtimeBeforeOpenDir = nil })
	if err := os.Symlink(extFile, filepath.Join(root, "file-link")); err != nil {
		t.Fatal(err)
	}

	removeErr := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: runID})
	runtimeBeforeOpenDir = nil
	if !substituted {
		t.Fatal("the substitution point was never reached")
	}
	if substituteErr != nil {
		t.Fatalf("adversary could not substitute the directory: %v", substituteErr)
	}
	if removeErr == nil {
		t.Fatal("removal followed a substituted symlink")
	}
	assertExternalUnchanged(t, extFile, extDir)
	if gen, ok, err := ReadRuntimeGeneration(jobID); err != nil || !ok || gen.Owner.RunID != runID {
		t.Fatalf("generation record after a failed removal = %+v ok=%v err=%v; a retry must re-verify it", gen, ok, err)
	}

	if err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: runID}); err != nil {
		t.Fatalf("retry after the substitution: %v", err)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("root survived the retry: %v", err)
	}
	assertExternalUnchanged(t, extFile, extDir)
}

// A busy fence defers cleanup without changing anything; the same cleanup
// succeeds once the holder releases it.
func TestRemoveRuntimeGenerationDefersWhileFenceIsHeld(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID, runID = int64(4263), int64(919)
	root := prepareRestrictiveGeneration(t, jobID, runID, "owned")
	prevWait := runtimeFenceWait
	runtimeFenceWait = 50 * time.Millisecond
	t.Cleanup(func() { runtimeFenceWait = prevWait })

	holder, err := acquireRuntimeFence(jobID)
	if err != nil {
		t.Fatal(err)
	}
	err = RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: runID})
	holder.release()
	if !errors.Is(err, ErrRuntimeFenceBusy) {
		t.Fatalf("cleanup behind a held fence = %v, want ErrRuntimeFenceBusy", err)
	}
	assertRestrictiveTreeIntact(t, root, "owned")
	if err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: runID}); err != nil {
		t.Fatalf("cleanup after release: %v", err)
	}
}

// A removal that empties the tree but cannot unlink the root (the jobs
// directory refuses writes) keeps the generation record, so the retry after
// the blocker is gone still identifies and finishes the same generation.
func TestRemoveRuntimeGenerationKeepsIdentityWhenRootUnlinkFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-based failure needs a non-root tester")
	}
	t.Setenv("HOME", t.TempDir())
	const jobID, runID = int64(4264), int64(920)
	root := prepareRestrictiveGeneration(t, jobID, runID, "owned")
	jobsDir := filepath.Dir(root)
	if err := os.Chmod(jobsDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(jobsDir, 0o755) })

	if err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: runID}); err == nil {
		t.Fatal("removal reported success while the root could not be unlinked")
	}
	if info, err := os.Stat(jobsDir); err != nil || info.Mode().Perm() != 0o555 {
		t.Fatalf("cleanup changed the jobs directory outside the owned tree: %v, %v", info, err)
	}
	if gen, ok, err := ReadRuntimeGeneration(jobID); err != nil || !ok || gen.Owner.RunID != runID {
		t.Fatalf("generation record lost after a partial removal: %+v ok=%v err=%v", gen, ok, err)
	}
	if err := os.Chmod(jobsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := RemoveRuntimeGeneration(root, AttemptOwnership{JobID: jobID, RunID: runID}); err != nil {
		t.Fatalf("retry after the blocker was removed: %v", err)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("root survived the retry: %v", err)
	}
}

// Preparation that fails discards its partial generation instead of leaving
// an orphan; a previous generation it replaced is not resurrected.
func TestFailedPreparationDiscardsPartialGeneration(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID = int64(4265)
	root := prepareRestrictiveGeneration(t, jobID, 921, "old")
	errFetch := errors.New("simulated fetch failure")
	err := PrepareRuntimeGeneration(jobID, 922, func() error {
		if err := writeRestrictiveRuntimeTree(filepath.Join(root, "source"), "partial"); err != nil {
			return err
		}
		return errFetch
	})
	if !errors.Is(err, errFetch) {
		t.Fatalf("preparation error = %v, want the fetch failure", err)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("partial generation survived a failed preparation: %v", err)
	}
	if _, ok, err := ReadRuntimeGeneration(jobID); ok || err != nil {
		t.Fatalf("failed preparation left a generation record: ok=%v err=%v", ok, err)
	}
}

type recoveredCaptureManager struct {
	captures chan PostJobCapture
}

func (*recoveredCaptureManager) WaitForWorkdir(string) error { return nil }
func (*recoveredCaptureManager) WaitForAll()                 {}
func (m *recoveredCaptureManager) StartPostJob(_ context.Context, capture PostJobCapture) {
	m.captures <- capture
}

// A completion recovered after a runner restart hands publication the same
// generation-fenced cleanup as a normally observed completion: its own
// generation is removed, a successor's re-preparation of the shared root is
// not. Without a post-job manager the runner releases the generation itself.
func TestRecoveredCompletionReleasesOnlyItsOwnGeneration(t *testing.T) {
	for _, mode := range []string{"own-generation", "successor-prepared", "no-manager"} {
		t.Run(mode, func(t *testing.T) {
			r, _ := initTestRunner(t)
			var manager *recoveredCaptureManager
			if mode != "no-manager" {
				manager = &recoveredCaptureManager{captures: make(chan PostJobCapture, 1)}
				r.PostJobManager = manager
			}
			const jobID, runID = int64(4266), int64(923)
			root := prepareRestrictiveGeneration(t, jobID, runID, "recovered")
			workDir := filepath.Join(root, "source", "project")
			paths := NewJobPaths(r.logDir, jobID)
			if err := os.MkdirAll(filepath.Dir(paths.Completion), 0o755); err != nil {
				t.Fatal(err)
			}
			startedAt := r.now().Unix() - 60
			running := RunningJobState{RunID: runID, StartedAt: startedAt, DiskPath: workDir}
			if err := WriteCompletionRecord(paths, ExitInfo{}, running, "", "", startedAt, r.now().Unix(), nil); err != nil {
				t.Fatal(err)
			}
			r.state.AddRunning(strconv.FormatInt(jobID, 10), running)
			if mode == "successor-prepared" {
				prepareRestrictiveGeneration(t, jobID, runID+1, "successor")
			}

			r.refreshRunningJobs()

			if manager == nil {
				deadline := time.Now().Add(5 * time.Second)
				for {
					if _, err := os.Lstat(root); os.IsNotExist(err) {
						return
					}
					if time.Now().After(deadline) {
						t.Fatal("recovered completion without a manager did not release its generation")
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			var capture PostJobCapture
			select {
			case capture = <-manager.captures:
			case <-time.After(5 * time.Second):
				t.Fatal("recovered completion was not handed to publication")
			}
			if capture.CleanupDir != root || capture.RunID != runID {
				t.Fatalf("recovered capture cleanup = %q run %d; want the per-job root %q for run %d",
					capture.CleanupDir, capture.RunID, root, runID)
			}
			// The publication chain releases exactly this capture's generation.
			err := RemoveRuntimeGeneration(capture.CleanupDir, AttemptOwnership{JobID: capture.JobID, RunID: capture.RunID})
			if mode == "successor-prepared" {
				if !errors.Is(err, ErrOwnershipMismatch) {
					t.Fatalf("recovered cleanup over a successor = %v, want ErrOwnershipMismatch", err)
				}
				assertRestrictiveTreeIntact(t, root, "successor")
				return
			}
			if err != nil {
				t.Fatalf("recovered cleanup of its own generation: %v", err)
			}
			if _, err := os.Lstat(root); !os.IsNotExist(err) {
				t.Fatalf("recovered generation survived its cleanup: %v", err)
			}
		})
	}
}
