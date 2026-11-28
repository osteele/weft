package daemoncontrol

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

var syscall0 = syscall.Signal(0)

const claimLossExitCode = 3

func claimTestPaths(dir string) Paths {
	return Paths{
		PIDFile:    filepath.Join(dir, "daemon.pid"),
		LockFile:   filepath.Join(dir, "daemon.lock"),
		SocketFile: filepath.Join(dir, "daemon.sock"),
		StdoutLog:  filepath.Join(dir, "out.log"),
		StderrLog:  filepath.Join(dir, "err.log"),
		PlistFile:  filepath.Join(dir, "daemon.plist"),
	}
}

// TestHelperProcessClaimIdentity is a claimant in the launch race below. A
// winner reports on stdout and holds its claim until killed; a loser exits
// with claimLossExitCode.
func TestHelperProcessClaimIdentity(t *testing.T) {
	dir := os.Getenv("WEFT_DAEMONCONTROL_CLAIM_DIR")
	if os.Getenv("WEFT_DAEMONCONTROL_HELPER") != "claim-identity" || dir == "" {
		return
	}
	if _, err := ClaimIdentity(claimTestPaths(dir), os.Getpid(), "race-test"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(claimLossExitCode)
	}
	fmt.Println("claimed")
	// Not select{}: with no other goroutine, the runtime aborts it as a
	// deadlock, releasing the lock mid-race.
	time.Sleep(time.Hour)
}

type claimant struct {
	cmd    *exec.Cmd
	stderr *bytes.Buffer
	done   chan error
	won    chan struct{}
}

// outcome is the first thing a claimant reports: that it won, or how it
// exited.
type outcome struct {
	c       *claimant
	won     bool
	exitErr error
}

func startClaimant(t *testing.T, dir string) *claimant {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcessClaimIdentity$")
	cmd.Env = append(os.Environ(), "WEFT_DAEMONCONTROL_HELPER=claim-identity", "WEFT_DAEMONCONTROL_CLAIM_DIR="+dir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	c := &claimant{cmd: cmd, stderr: &bytes.Buffer{}, done: make(chan error, 1), won: make(chan struct{})}
	cmd.Stderr = c.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start claimant: %v", err)
	}
	scanned := make(chan struct{})
	go func() {
		defer close(scanned)
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if scanner.Text() == "claimed" {
				close(c.won)
			}
		}
	}()
	go func() {
		// Wait closes stdout, so finish reading it first.
		<-scanned
		c.done <- cmd.Wait()
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-c.done
	})
	return c
}

// firstOutcome reports whichever comes first for c: winning, or exiting.
func firstOutcome(c *claimant, results chan<- outcome) {
	select {
	case <-c.won:
		results <- outcome{c: c, won: true}
	case err := <-c.done:
		// Put the result back for the cleanup, which also waits on done.
		c.done <- err
		results <- outcome{c: c, exitErr: err}
	}
}

func readPIDFileValue(t *testing.T, path string) int {
	t.Helper()
	pid, ok, err := ReadPID(path)
	if err != nil || !ok {
		t.Fatalf("read pid file %s: ok=%v err=%v", path, ok, err)
	}
	return pid
}

// TestConcurrentClaimsAdmitOneDaemon: many clients may launch the daemon at
// once (one read-only dashboard per agent session). Exactly one launch may
// win, and the losers must exit without touching the winner's pid or
// metadata files.
func TestConcurrentClaimsAdmitOneDaemon(t *testing.T) {
	dir := t.TempDir()
	paths := claimTestPaths(dir)
	const n = 8
	claimants := make([]*claimant, n)
	for i := range claimants {
		claimants[i] = startClaimant(t, dir)
	}

	results := make(chan outcome, n)
	for _, c := range claimants {
		go firstOutcome(c, results)
	}
	var winner *claimant
	losers := 0
	deadline := time.After(20 * time.Second)
	for range n {
		select {
		case r := <-results:
			if r.won {
				if winner != nil {
					t.Fatalf("two claimants won: PIDs %d and %d", winner.cmd.Process.Pid, r.c.cmd.Process.Pid)
				}
				winner = r.c
				continue
			}
			var exitErr *exec.ExitError
			if !errors.As(r.exitErr, &exitErr) || exitErr.ExitCode() != claimLossExitCode {
				t.Fatalf("claimant %d exited with %v, stderr %q", r.c.cmd.Process.Pid, r.exitErr, r.c.stderr.String())
			}
			if !strings.Contains(r.c.stderr.String(), "daemon lock already held") {
				t.Fatalf("loser failed for a reason other than the lock: %q", r.c.stderr.String())
			}
			losers++
		case <-deadline:
			t.Fatalf("claim race did not settle: winner=%v losers=%d", winner != nil, losers)
		}
	}
	if winner == nil || losers != n-1 {
		t.Fatalf("winner=%v losers=%d, want one winner and %d losers", winner != nil, losers, n-1)
	}
	winnerPID := winner.cmd.Process.Pid
	if got := readPIDFileValue(t, paths.PIDFile); got != winnerPID {
		t.Fatalf("pid file = %d, want the winner's %d", got, winnerPID)
	}
	meta, err := ReadMetadata(paths)
	if err != nil || meta == nil || meta.PID != winnerPID {
		t.Fatalf("metadata = %+v (err %v), want the winner's PID %d", meta, err, winnerPID)
	}

	// The lock dies with its holder: a crashed daemon must not keep a
	// successor out.
	_ = winner.cmd.Process.Kill()
	<-winner.done
	winner.done <- nil
	successor := startClaimant(t, dir)
	select {
	case <-successor.won:
	case err := <-successor.done:
		successor.done <- err
		t.Fatalf("successor could not claim after the winner died: %v, stderr %q", err, successor.stderr.String())
	case <-time.After(10 * time.Second):
		t.Fatal("successor did not claim within 10s")
	}
	if got := readPIDFileValue(t, paths.PIDFile); got != successor.cmd.Process.Pid {
		t.Fatalf("pid file = %d after succession, want %d", got, successor.cmd.Process.Pid)
	}
}

// TestLaunchPlanNeverReplacesALiveDaemon: EnsureRunning serves clients that
// must not manage the daemon, so a live daemon, stale binary or not, is
// left alone.
func TestLaunchPlanNeverReplacesALiveDaemon(t *testing.T) {
	cases := []struct {
		name   string
		status Status
		want   launchPlan
	}{
		{"live", Status{Live: true}, launchNone},
		{"live stale binary", Status{Live: true, ActiveBinaryStale: true}, launchNone},
		{"live installed", Status{Live: true, Installed: true}, launchNone},
		{"stopped installed", Status{Installed: true}, launchViaLaunchd},
		{"stopped", Status{}, launchDetached},
		{"stale pid file", Status{HasPID: true, Stale: true}, launchDetached},
	}
	for _, tc := range cases {
		if got := launchPlanFor(tc.status); got != tc.want {
			t.Errorf("%s: launchPlanFor = %v, want %v", tc.name, got, tc.want)
		}
	}
}
