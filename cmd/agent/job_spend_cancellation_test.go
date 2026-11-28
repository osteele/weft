package main

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/jobspend"
	"github.com/osteele/weft/internal/runner"
)

func TestEarlyCancellationReceiptRequiresPositiveAdmissionAndPreservesNativeReason(t *testing.T) {
	old := jobSpendStateDir
	jobSpendStateDir = t.TempDir()
	t.Cleanup(func() { jobSpendStateDir = old })
	capCents, capMicros := 100, int64(1_000_000)
	mk := func(id int64) cloud.AgentJob {
		g := jobspend.Grant{Scope: jobspend.Scope, JobID: id, AttemptID: id + 1, CapMicros: &capMicros, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: 500_000}
		return cloud.AgentJob{ID: id, RunID: id + 1, MaxSpendCents: &capCents, SpendGrant: &g}
	}
	cfg := jobSequenceConfig{LogDir: t.TempDir()}
	absent := mk(201)
	recordEarlyJobFailure(cfg, absent, "", 125, nil)
	if _, err := os.Stat(spendStatePath(absent.ID, absent.RunID)); !os.IsNotExist(err) {
		t.Fatalf("missing admission fabricated refund: %v", err)
	}
	noStart := mk(202)
	if err := admitJobSpend(&noStart); err != nil {
		t.Fatal(err)
	}
	recordEarlyJobFailure(cfg, noStart, "", 125, nil)
	r, err := readSpendState(spendStatePath(noStart.ID, noStart.RunID))
	if err != nil || r.Outcome != jobspend.ReceiptNeverStarted {
		t.Fatalf("no-start evidence %+v: %v", r, err)
	}
	rec, err := runner.ReadCompletionRecord(runner.NewJobPaths(cfg.LogDir, noStart.ID))
	if err != nil || rec.FailureReason != "" || rec.ExitCode != 125 || rec.RentalSpend == nil || rec.RentalSpend.Outcome != jobspend.ReceiptNeverStarted {
		t.Fatalf("native no-start cancel %+v: %v", rec, err)
	}
	metered := mk(203)
	if err := beginJobSpend(&metered, time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	recordEarlyJobFailure(cfg, metered, "", 125, nil)
	r, err = readSpendState(spendStatePath(metered.ID, metered.RunID))
	if err != nil || r.Outcome != jobspend.ReceiptMetered || r.Micros <= 0 {
		t.Fatalf("metered cancel %+v: %v", r, err)
	}
	failed := mk(204)
	if err := beginJobSpend(&failed, time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	recordPrewarmFailure(cfg, failed, setupPrewarmResult{err: errors.New("HF input unavailable"), failureReason: "input_unavailable", exitInfo: runner.ExitInfo{ExitCode: 1}}, nil)
	r, err = readSpendState(spendStatePath(failed.ID, failed.RunID))
	if err != nil || r.Outcome != jobspend.ReceiptMetered || r.Micros <= 0 {
		t.Fatalf("metered failure %+v: %v", r, err)
	}
}
