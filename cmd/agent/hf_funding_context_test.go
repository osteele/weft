package main

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/jobspend"
	"github.com/osteele/weft/internal/runner"
)

func TestChargedHFStopsAtFundedAllowanceWithoutConsumingWallBudget(t *testing.T) {
	fixture := makeNativeHFTransferFixture(t, 757, 758)
	previous := jobSpendStateDir
	jobSpendStateDir = t.TempDir()
	t.Cleanup(func() { jobSpendStateDir = previous })
	capCents, capMicros := 1, int64(10_000)
	fixture.job.MaxSpendCents = &capCents
	fixture.job.WallTimeSeconds = 1
	fixture.job.SpendGrant = &jobspend.Grant{Scope: jobspend.Scope, JobID: fixture.job.ID, AttemptID: fixture.job.RunID, CapMicros: &capMicros, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: 2_500}
	started := time.Now()
	if err := beginJobSpend(&fixture.job, started); err != nil {
		t.Fatal(err)
	}
	live := func() time.Time { return time.Unix(0, fixture.job.SpendDeadline) }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan setupPrewarmResult, 1)
	joined := false
	t.Cleanup(func() {
		cancel()
		if !joined {
			select {
			case <-done:
			case <-time.After(runner.DefaultKillGrace + 5*time.Second):
				t.Error("funded HF owner did not join")
			}
		}
	})
	cfg := jobSequenceConfig{LogDir: t.TempDir()}
	go func() { done <- runSetupPrewarmWithSpend(ctx, fixture.job, cfg, fixture.job.Dir, false, live) }()
	awaitAgentOwnedFile(t, fixture.ready)
	select {
	case result := <-done:
		joined = true
		if result.ok || result.exitInfo.ExitCode != 124 || result.failureReason != db.FailureReasonJobSpendCap {
			t.Fatalf("funded HF outcome: %+v", result)
		}
	case <-time.After(runner.DefaultKillGrace + 5*time.Second):
		t.Fatal("HF exceeded its last funded allowance")
	}
	if _, err := os.Stat(fixture.wallPassed); err != nil {
		t.Fatalf("HF was incorrectly charged against the one-second wall budget: %v", err)
	}
	if _, err := os.Stat(fixture.stopped); err != nil {
		t.Fatalf("HF did not finish owned TERM grace: %v", err)
	}
	if err := finalizeSpendState(fixture.job.ID, fixture.job.RunID, time.Now()); err != nil {
		t.Fatal(err)
	}
	receipt, err := readSpendState(spendStatePath(fixture.job.ID, fixture.job.RunID))
	if err != nil || receipt.Outcome != jobspend.ReceiptMetered || receipt.StartedUnixNano != started.UnixNano() || receipt.Micros < 2_500 {
		t.Fatalf("HF meter/finality lost: %+v %v", receipt, err)
	}
}
