package runner

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

func TestSingleJobWaitsForDescendantGraceBeforeCompletion(t *testing.T) {
	dir, logs := t.TempDir(), t.TempDir()
	command := `sh -c 'trap "echo graceful > child-stopped; exit 0" TERM; echo ready > child-ready; while :; do sleep 0.05; done' &
while [ ! -f child-ready ]; do sleep 0.01; done
exit 0`
	type result struct {
		exit ExitInfo
		err  error
	}
	done := make(chan result, 1)
	go func() {
		exit, err := RunSingleJob(context.Background(), SingleJobConfig{JobID: 617, Job: opsqueue.CommandJob{RunID: 618, Cmd: command, Dir: dir, SetupPolicy: "none"}, LogDir: logs, WorkingDir: dir, SkipProbes: true})
		done <- result{exit, err}
	}()
	select {
	case got := <-done:
		if got.err != nil || got.exit.ExitCode != 0 {
			t.Fatalf("owned tree: %+v %v", got.exit, got.err)
		}
	case <-time.After(DefaultKillGrace + 5*time.Second):
		t.Fatal("owned descendant did not drain")
	}
	if _, err := os.Stat(filepath.Join(dir, "child-stopped")); err != nil {
		t.Fatalf("descendant lost its TERM grace: %v", err)
	}
	paths := NewJobPaths(logs, 617)
	completion, err := ReadCompletionRecord(paths)
	if err != nil || completion.RunID != 618 || completion.ExitCode != 0 {
		t.Fatalf("known final completion: %+v %v", completion, err)
	}
	if _, err := os.Stat(paths.PGID); !os.IsNotExist(err) {
		t.Fatalf("drained group identity was retained: %v", err)
	}
}
