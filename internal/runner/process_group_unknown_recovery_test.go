package runner

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestUnknownGroupCensusCannotAuthorizeOrphanKill(t *testing.T) {
	r, _ := initTestRunner(t)
	r.nowFunc = time.Now
	cmd := startZombieWithLiveDescendant(t)
	pgid := cmd.Process.Pid
	nativePS, err := exec.LookPath("ps")
	if err != nil {
		t.Fatal(err)
	}
	liveMember := func() bool {
		t.Helper()
		listing, err := exec.Command(nativePS, "-eo", "pgid=,stat=").Output()
		if err != nil {
			t.Fatal(err)
		}
		for line := range strings.SplitSeq(string(listing), "\n") {
			fields := strings.Fields(line)
			if len(fields) != 2 {
				continue
			}
			group, err := strconv.Atoi(fields[0])
			if err == nil && group == pgid && !strings.Contains(fields[1], "Z") {
				return true
			}
		}
		return false
	}
	if observeProcessGroup(pgid) != processGroupPresent || !liveMember() {
		t.Fatal("native positive census did not establish a live owned descendant")
	}
	paths := NewJobPaths(r.logDir, 3999)
	for _, path := range []string{paths.PID, paths.PGID} {
		if err := os.WriteFile(path, []byte(fmt.Sprintf("%d\n", pgid)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(paths.Status, []byte("7\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	running := RunningJobState{RunID: 9199, StartedAt: time.Now().Add(-time.Second).Unix(), RAMReservationKB: 4096}
	r.state.AddRunning("3999", running)
	badPS := t.TempDir()
	script := fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = \"-eo\" ]; then exit 1; fi\nexec %q \"$@\"\n", nativePS)
	if err := os.WriteFile(filepath.Join(badPS, "ps"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", badPS+string(os.PathListSeparator)+os.Getenv("PATH"))
	if !CheckProcessZombie(pgid) {
		t.Fatal("group-observer failure also hid the positive zombie identity")
	}
	if observeProcessGroup(pgid) != processGroupUnknown || !CheckProcessGroupAlive(pgid) {
		t.Fatal("failed observer did not remain unknown and conservatively occupied")
	}
	r.refreshRunningJobs()
	current, ok := r.state.GetRunning("3999")
	if !ok || !exactRunningAttempt(current, running) || !liveMember() {
		t.Fatal("unknown census authorized a signal or released physical occupancy")
	}
	if _, err := os.Stat(paths.KillReason); !os.IsNotExist(err) {
		t.Fatalf("unknown census wrote a kill marker: %v", err)
	}
	if _, err := ReadCompletionRecord(paths); err == nil {
		t.Fatal("unknown census authorized terminal publication")
	}
}
