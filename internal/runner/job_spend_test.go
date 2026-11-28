package runner

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestJobSpendExpiredDeadlineNeverRunsUserCommand(t *testing.T) {
	work := t.TempDir()
	logs := t.TempDir()
	ei, _ := RunSingleJob(context.Background(), SingleJobConfig{JobID: 91, Job: opsqueue.CommandJob{RunID: 17, Cmd: "touch forbidden", Dir: work, SetupPolicy: "none"}, LogDir: logs, SkipProbes: true, SpendDeadline: func() time.Time { return time.Unix(1, 0) }})
	if ei.ExitCode != 124 {
		t.Fatalf("exit=%+v", ei)
	}
	if _, err := os.Stat(filepath.Join(work, "forbidden")); !os.IsNotExist(err) {
		t.Fatalf("command ran: %v", err)
	}
	if reason := ReadFailureReasonFile(NewJobPaths(logs, 91).FailureReason); reason != db.FailureReasonJobSpendCap {
		t.Fatalf("reason=%s", reason)
	}
}

func runSpendCommand(t *testing.T, id int64, deadline func() time.Time, wall time.Duration, command string) (ExitInfo, string, string) {
	t.Helper()
	work, logs := t.TempDir(), t.TempDir()
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{JobID: id, Job: opsqueue.CommandJob{RunID: id + 1, Cmd: command, Dir: work, SetupPolicy: "none"}, LogDir: logs, SkipProbes: true, SpendDeadline: deadline, WallTime: wall, SampleInterval: 20 * time.Millisecond})
	if err != nil {
		t.Logf("runner: %v", err)
	}
	return ei, work, logs
}

func TestJobSpendLiveRenewalOutlivesOriginalAllowance(t *testing.T) {
	var funded atomic.Int64
	start := time.Now()
	funded.Store(start.Add(350 * time.Millisecond).UnixNano())
	timer := time.AfterFunc(90*time.Millisecond, func() { funded.Store(start.Add(2 * time.Second).UnixNano()) })
	defer timer.Stop()
	ei, work, _ := runSpendCommand(t, 93, func() time.Time { return time.Unix(0, funded.Load()) }, 0, "sleep 0.65; touch finished")
	if ei.ExitCode != 0 || time.Since(start) <= 350*time.Millisecond {
		t.Fatalf("renewal did not extend live command: %+v", ei)
	}
	if _, err := os.Stat(filepath.Join(work, "finished")); err != nil {
		t.Fatal(err)
	}
}

func TestJobSpendUnavailableStopsTargetWhileSiblingLives(t *testing.T) {
	sibling := make(chan struct{})
	go func() { defer close(sibling); runSpendCommand(t, 94, nil, 0, "sleep 2") }()
	ei, work, _ := runSpendCommand(t, 95, func() time.Time { return time.Unix(1, 0) }, 0, "sleep 2; touch forbidden")
	if ei.ExitCode != 124 {
		t.Fatalf("unfunded exit: %+v", ei)
	}
	select {
	case <-sibling:
		t.Fatal("sibling ended with target")
	default:
	}
	if _, err := os.Stat(filepath.Join(work, "forbidden")); !os.IsNotExist(err) {
		t.Fatalf("target ran: %v", err)
	}
	<-sibling
}

func TestJobSpendZeroCallbackIsUncapped(t *testing.T) {
	ei, work, _ := runSpendCommand(t, 97, func() time.Time { return time.Time{} }, 0, "touch finished")
	if ei.ExitCode != 0 {
		t.Fatalf("uncapped exit: %+v", ei)
	}
	if _, err := os.Stat(filepath.Join(work, "finished")); err != nil {
		t.Fatal(err)
	}
}

func TestJobSpendIndependentRentalBoundWins(t *testing.T) {
	work, logs := t.TempDir(), t.TempDir()
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 98, Job: opsqueue.CommandJob{RunID: 99, Cmd: "sleep 1", Dir: work, SetupPolicy: "none"},
		LogDir: logs, SkipProbes: true, MaxTime: 200 * time.Millisecond, RentalLifetimeBudget: true,
		SpendDeadline: func() time.Time { return time.Now().Add(time.Hour) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if ei.ExitCode != 124 {
		t.Fatalf("rental bound exit: %+v", ei)
	}
	if reason := ReadFailureReasonFile(NewJobPaths(logs, 98).FailureReason); reason != FailureReasonRentalLifetimeTimeout {
		t.Fatalf("reason=%s", reason)
	}
}

func TestJobSpendIndependentWallBoundWins(t *testing.T) {
	ei, _, logs := runSpendCommand(t, 96, func() time.Time { return time.Now().Add(time.Hour) }, 180*time.Millisecond, "sleep 1")
	if ei.ExitCode != 124 {
		t.Fatalf("wall bound exit: %+v", ei)
	}
	if reason := ReadFailureReasonFile(NewJobPaths(logs, 96).FailureReason); reason != FailureReasonWallTimeout {
		t.Fatalf("reason=%s", reason)
	}
}
