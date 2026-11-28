package cmd

import (
	"bytes"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/spf13/cobra"
)

func TestPruneLookaheadCancelsAndJoinsOnConsumerFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	secondStarted := make(chan struct{})
	var active, peak, started atomic.Int32
	prepare := func(ctx context.Context, scope string) (localPrunePlan, error) {
		started.Add(1)
		n := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); n > old; old = peak.Load() {
			if peak.CompareAndSwap(old, n) {
				break
			}
		}
		if scope == "second" {
			close(secondStarted)
		}
		if scope == "first" {
			select {
			case <-secondStarted:
				return localPrunePlan{ScopeRoot: scope}, nil
			case <-ctx.Done():
				return localPrunePlan{}, ctx.Err()
			}
		}
		<-ctx.Done()
		return localPrunePlan{}, ctx.Err()
	}
	stop := errors.New("deletion failed")
	consumed := 0
	err := preparePrunePlans(ctx, []string{"first", "second", "third", "fourth"}, prepare, func(plan localPrunePlan) error {
		consumed++
		if plan.ScopeRoot != "first" {
			t.Errorf("consumed a later project before the first: %s", plan.ScopeRoot)
		}
		return stop
	})
	if !errors.Is(err, stop) || ctx.Err() != nil {
		t.Fatalf("first result waited for blocked future projects: %v (outer context %v)", err, ctx.Err())
	}
	if active.Load() != 0 || peak.Load() > pruneProjectLookahead || started.Load() != 3 || consumed != 1 {
		t.Fatalf("unbounded, unjoined, or unordered pipeline: active=%d peak=%d started=%d consumed=%d", active.Load(), peak.Load(), started.Load(), consumed)
	}
}

func pruneRentalPlanner(t *testing.T, scope string, store pruneObjectStore, includeArtifacts bool) *localPrunePlanner {
	t.Helper()
	database := setupPruneTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", scope, "echo prune", "prune planning")
	if err != nil {
		t.Fatal(err)
	}
	launchID := int64(1)
	return &localPrunePlanner{
		database: database, jobs: []*db.Job{{ID: jobID, WorkingDir: scope, LaunchID: &launchID}},
		store: newPruneRemoteStore(store, pruneR2Concurrency), scopes: []string{scope},
		includeOutputs: true, includeArtifacts: includeArtifacts, now: time.Now(),
	}
}

func TestPruneEmptyOutputScanCancelsUnneededRemoteDiscovery(t *testing.T) {
	scope := t.TempDir()
	store := pruneCatalogStoreFixture{list: func(ctx context.Context, _ string) ([]r2.ObjectInfo, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	planner := pruneRentalPlanner(t, scope, store, false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	plan, err := planner.plan(ctx, scope)
	if err != nil || ctx.Err() != nil || len(plan.Files) != 0 {
		t.Fatalf("empty complete disk scan did not cancel unnecessary R2 discovery: plan=%+v err=%v context=%v", plan, err, ctx.Err())
	}
}

func TestPruneEmptyOutputsDoNotHideExplicitCloudArtifact(t *testing.T) {
	scope := t.TempDir()
	candidate := pruneTestFile(t, scope, "checkpoints/result", "saved outside outputs")
	body := []byte("saved outside outputs")
	var object r2.ObjectInfo
	store := pruneCatalogStoreFixture{
		list: func(ctx context.Context, _ string) ([]r2.ObjectInfo, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return []r2.ObjectInfo{object}, nil
		},
		head: func(context.Context, string) (*r2.ObjectInfo, error) { return &object, nil },
		download: func(_ context.Context, _ string, dst io.Writer, _ time.Duration) (int64, error) {
			return io.Copy(dst, bytes.NewReader(body))
		},
	}
	planner := pruneRentalPlanner(t, scope, store, true)
	object = r2.ObjectInfo{
		Key:       r2keys.JobAttemptArtifactFilesPrefix(planner.jobs[0].ID, 23) + candidate.RelPath,
		SizeBytes: int64(len(body)), ETag: fmt.Sprintf("\"%x\"", md5.Sum(body)),
	}
	plan, err := planner.plan(context.Background(), scope)
	if err != nil || len(plan.Files) != 1 || plan.Files[0].RelPath != candidate.RelPath {
		t.Fatalf("artifact outside empty output dirs was missed: %+v; %v", plan, err)
	}
	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	result, err := pruneOneScope(cmd, plan, false, planner.store, planner.scopes)
	if err != nil || result.Files != 1 || result.Bytes != candidate.Size {
		t.Fatalf("apply cloud-backed artifact: %+v; %v", result, err)
	}
	if _, err := os.Stat(candidate.AbsPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("verified cloud-backed artifact not deleted: %v", err)
	}
}

func TestPruneArtifactsOnlyPreservesOutputOnlyCopies(t *testing.T) {
	for _, runID := range []int64{0, 23} {
		t.Run(fmt.Sprintf("run-%d", runID), func(t *testing.T) {
			scope := t.TempDir()
			body := []byte("verified backup")
			output := pruneTestFile(t, scope, "output/output-only", string(body))
			explicitOutput := pruneTestFile(t, scope, "output/explicit-artifact", string(body))
			checkpoint := pruneTestFile(t, scope, "checkpoints/result", string(body))
			cached := pruneTestFile(t, scope, "output/cached-artifact", string(body))
			var objects []r2.ObjectInfo
			store := pruneCatalogStoreFixture{
				list: func(context.Context, string) ([]r2.ObjectInfo, error) { return objects, nil },
				head: func(_ context.Context, key string) (*r2.ObjectInfo, error) {
					for _, object := range objects {
						if object.Key == key {
							return &object, nil
						}
					}
					return nil, fmt.Errorf("unexpected object: %s", key)
				},
			}
			planner := pruneRentalPlanner(t, scope, store, true)
			planner.includeOutputs = false
			jobID := planner.jobs[0].ID
			for _, key := range []string{
				r2keys.JobAttemptOutputsPrefix(jobID, runID) + output.RelPath,
				r2keys.JobAttemptArtifactFilesPrefix(jobID, runID) + explicitOutput.RelPath,
				r2keys.JobAttemptArtifactFilesPrefix(jobID, runID) + checkpoint.RelPath,
			} {
				objects = append(objects, r2.ObjectInfo{
					Key: key, SizeBytes: int64(len(body)), ETag: fmt.Sprintf("\"%x\"", md5.Sum(body)),
				})
			}
			// A central cache copy is disposable and never a prune backing.
			if err := artifacts.StoreLocalArtifact(planner.database, jobID, cached.RelPath, cached.AbsPath); err != nil {
				t.Fatal(err)
			}
			plan, err := planner.plan(context.Background(), scope)
			if err != nil || len(plan.Files) != 2 {
				t.Fatalf("artifacts-only plan selected the wrong category: %+v; %v", plan, err)
			}
			cmd := &cobra.Command{}
			cmd.SetContext(context.Background())
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			result, err := pruneOneScope(cmd, plan, false, planner.store, planner.scopes)
			if err != nil || result.Files != 2 || result.Bytes != 2*int64(len(body)) {
				t.Fatalf("apply artifacts-only plan: %+v; %v", result, err)
			}
			for _, kept := range []localPruneCandidate{output, cached} {
				got, err := os.ReadFile(kept.AbsPath)
				if err != nil || !bytes.Equal(got, body) {
					t.Fatalf("%s changed without a published backing in scope: %q; %v", kept.RelPath, got, err)
				}
			}
			for _, candidate := range []localPruneCandidate{explicitOutput, checkpoint} {
				if _, err := os.Stat(candidate.AbsPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("verified explicit artifact was not deleted: %s; %v", candidate.RelPath, err)
				}
			}
		})
	}
}

func TestPruneConfirmationDoesNotAddUnpreviewedFiles(t *testing.T) {
	database := setupPruneTestDB(t)
	resetPruneGlobals(t)
	scope := t.TempDir()
	jobID := writeRestorableOutput(t, database, scope, "approved", 10)
	pruneLocalDir = scope
	oldPrompt := pruneConfirmApply
	t.Cleanup(func() { pruneConfirmApply = oldPrompt })
	pruneConfirmApply = func(*cobra.Command) (bool, error) {
		added := pruneTestFile(t, scope, "output/not-previewed", "newly backed up")
		publishPruneBacking(t, jobID, added.RelPath, added.AbsPath)
		return true, nil
	}
	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	if err := runArtifactPrune(cmd, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(scope, "output/approved")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("approved file was not deleted: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(scope, "output/not-previewed"))
	if err != nil || string(got) != "newly backed up" {
		t.Fatalf("confirmation deleted an unpreviewed file: %q; %v", got, err)
	}
}

func TestPruneConfirmationRetainsSameSizeSameMtimeEdit(t *testing.T) {
	database := setupPruneTestDB(t)
	resetPruneGlobals(t)
	scope := t.TempDir()
	writeRestorableOutput(t, database, scope, "changed", 10)
	path := filepath.Join(scope, "output/changed")
	original, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	pruneLocalDir = scope
	oldPrompt := pruneConfirmApply
	t.Cleanup(func() { pruneConfirmApply = oldPrompt })
	pruneConfirmApply = func(*cobra.Command) (bool, error) {
		if err := os.WriteFile(path, []byte("yyyyyyyyyy"), 0o644); err != nil {
			return false, err
		}
		return true, os.Chtimes(path, original.ModTime(), original.ModTime())
	}
	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	if err := runArtifactPrune(cmd, nil); err == nil {
		t.Fatal("apply must report the changed file retained from its prepared plan")
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "yyyyyyyyyy" {
		t.Fatalf("changed file was not preserved: %q; %v", got, err)
	}
}

func TestPruneEmptyDirectoryCleanupStaysWithinOpenedScope(t *testing.T) {
	scope, outside := t.TempDir(), t.TempDir()
	for _, dir := range []string{filepath.Join(scope, "output/empty"), filepath.Join(outside, "output/empty")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	keep := pruneTestFile(t, scope, "output/keep", "not a directory")
	if err := os.Symlink(outside, filepath.Join(scope, "linked")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scope, ".weft.toml"), []byte("[outputs]\ndirs = [\"output\", \"linked/output\"]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	removed, err := removeEmptyOutputDirs(scope, root)
	if err == nil || removed != 1 {
		t.Fatalf("expected one local empty directory removed and an escaping path rejected; removed=%d err=%v", removed, err)
	}
	pruneTestStillPresent(t, keep.AbsPath)
	if _, err := os.Stat(filepath.Join(outside, "output/empty")); err != nil {
		t.Fatalf("cleanup escaped its opened root: %v", err)
	}
}
