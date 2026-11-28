package campaign

import (
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestNewCloudAgentJobRejectsMissingRunID(t *testing.T) {
	job := &db.Job{
		ID:      7,
		Command: "echo hi",
	}
	if _, err := newCloudAgentJob(job, "/workspace/repo"); err == nil {
		t.Fatal("expected error for missing latest_run_id")
	}
}

func TestRemoteDirForAttemptWithoutSourceUsesPrivateTree(t *testing.T) {
	var previous string
	for _, runID := range []int64{710, 711} {
		job := &db.Job{ID: 71, LatestRunID: &runID, Command: "printf hello"}
		dir, err := remoteDirForAttempt(job)
		if err != nil {
			t.Fatalf("source-free run %d: %v", runID, err)
		}
		root, err := cloud.AttemptRootDir(job.ID, runID)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(dir, root+"/") {
			t.Fatalf("source-free run %d directory %q is not inside its own tree %q", runID, dir, root)
		}
		if dir == previous {
			t.Fatalf("distinct source-free physical attempts share directory %q", dir)
		}
		previous = dir
	}
}

func TestAssertNeedsClassified(t *testing.T) {
	t.Run("empty needs is fine", func(t *testing.T) {
		job := &db.Job{ID: 100}
		if err := assertNeedsClassified(job, nil); err != nil {
			t.Fatalf("assertNeedsClassified: %v", err)
		}
	})

	t.Run("rental need with matching CloudNeed passes", func(t *testing.T) {
		spec := "out/x.pkl:42"
		job := &db.Job{ID: 102, Needs: []string{spec}}
		cn := []cloud.CloudNeed{{Spec: spec, Path: "out/x.pkl", R2Key: "k"}}
		if err := assertNeedsClassified(job, cn); err != nil {
			t.Fatalf("assertNeedsClassified: %v", err)
		}
	})

	t.Run("CloudNeed without an R2 key is not a backing", func(t *testing.T) {
		spec := "out/x.pkl:42"
		job := &db.Job{ID: 103, Needs: []string{spec}}
		cn := []cloud.CloudNeed{{Spec: spec, Path: "out/x.pkl"}}
		if err := assertNeedsClassified(job, cn); err == nil {
			t.Fatal("need without R2 backing accepted")
		}
	})

	t.Run("rental need with empty classification fails (the wj1213 bug)", func(t *testing.T) {
		spec := "out/x.pkl:42"
		job := &db.Job{ID: 104, Needs: []string{spec}}
		err := assertNeedsClassified(job, nil)
		if err == nil {
			t.Fatal("expected invariant failure for unclassified rental need")
		}
	})
}
