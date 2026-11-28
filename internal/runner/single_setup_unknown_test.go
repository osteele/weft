package runner

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

func TestSingleJobSetupDescendantsReachKnownFailure(t *testing.T) {
	work, logs, bin := t.TempDir(), t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(work, "pixi.toml"), []byte("[project]\nname = 'test'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\n" + `sh -c 'trap "echo graceful > child-stopped; exit 0" TERM; echo ready > child-ready; while :; do sleep 0.05; done' &
while [ ! -f child-ready ]; do sleep 0.01; done
exit 1
`
	if err := os.WriteFile(filepath.Join(bin, "pixi"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	type result struct {
		exit ExitInfo
		err  error
	}
	done := make(chan result, 1)
	go func() {
		exit, err := RunSingleJob(context.Background(), SingleJobConfig{JobID: 619, Job: opsqueue.CommandJob{RunID: 620, Cmd: "touch forbidden", Dir: work}, LogDir: logs, SkipProbes: true, EnvironmentOverrides: []string{"PATH=" + bin + ":/usr/bin:/bin"}})
		done <- result{exit, err}
	}()
	select {
	case got := <-done:
		if got.err == nil || got.exit.ExitCode != 1 {
			t.Fatalf("known setup failure: %+v %v", got.exit, got.err)
		}
	case <-time.After(DefaultKillGrace + 5*time.Second):
		t.Fatal("setup descendant did not drain")
	}
	if _, err := os.Stat(filepath.Join(work, "child-stopped")); err != nil {
		t.Fatalf("setup descendant lost TERM grace: %v", err)
	}
	if _, err := os.Stat(filepath.Join(work, "forbidden")); !os.IsNotExist(err) {
		t.Fatalf("user code ran after setup failure: %v", err)
	}
	paths := NewJobPaths(logs, 619)
	completion, err := ReadCompletionRecord(paths)
	if err != nil || completion.RunID != 620 || completion.ExitCode != 1 {
		t.Fatalf("known setup completion: %+v %v", completion, err)
	}
	if _, err := os.Stat(paths.PGID); !os.IsNotExist(err) {
		t.Fatalf("drained setup group retained: %v", err)
	}
}
