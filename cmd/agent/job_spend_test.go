package main

import (
	"context"
	"encoding/json"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/jobspend"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
)

func TestJobSpendAgentIndependentAnchorsAndRestart(t *testing.T) {
	old := jobSpendStateDir
	jobSpendStateDir = t.TempDir()
	t.Cleanup(func() { jobSpendStateDir = old })
	capCents := 100
	capMicros := int64(1_000_000)
	mk := func(id int64) cloud.AgentJob {
		return cloud.AgentJob{ID: id, RunID: id, MaxSpendCents: &capCents, SpendGrant: &jobspend.Grant{Scope: jobspend.Scope, JobID: id, AttemptID: id, CapMicros: &capMicros, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: 1_000_000}}
	}
	start := time.Unix(1800000000, 0)
	first := mk(1)
	if err := beginJobSpend(&first, start); err != nil {
		t.Fatal(err)
	}
	if !jobSpendExpired(first, start.Add(1000*time.Second)) {
		t.Fatal("own cap did not exhaust")
	}
	second := mk(2)
	secondStart := start.Add(time.Hour)
	if err := beginJobSpend(&second, secondStart); err != nil {
		t.Fatal(err)
	}
	if jobSpendExpired(second, secondStart) || second.SpendDeadline != secondStart.Add(1000*time.Second).UnixNano() {
		t.Fatal("previous job consumed next cap")
	}
	resumed := mk(1)
	if err := beginJobSpend(&resumed, start.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if resumed.SpendDeadline != first.SpendDeadline {
		t.Fatal("container restart reset allowance")
	}
	missing := mk(3)
	missing.SpendGrant = nil
	if err := validateJobSpend(missing); err == nil {
		t.Fatal("missing grant became unlimited")
	}
	if setupPrewarmEligible("/other", second, "/next") {
		t.Fatal("setup escaped exact-attempt meter")
	}
	cfg := singleJobConfigForAgentJob(second, jobSequenceConfig{}, "/tmp", 0)
	if cfg.SpendDeadline != nil {
		t.Fatal("static monetary deadline leaked into independent wall config")
	}
}

func TestJobSpendAdmissionPositiveOutcomesAndMissingProof(t *testing.T) {
	old := jobSpendStateDir
	jobSpendStateDir = t.TempDir()
	t.Cleanup(func() { jobSpendStateDir = old })
	capCents, capMicros := 100, int64(1_000_000)
	grant := jobspend.Grant{Scope: jobspend.Scope, JobID: 41, AttemptID: 42, CapMicros: &capMicros, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: 500_000}
	job := cloud.AgentJob{ID: 41, RunID: 42, MaxSpendCents: &capCents, SpendGrant: &grant}
	if err := admitJobSpend(&job); err != nil {
		t.Fatal(err)
	}
	if err := finalizeSpendState(41, 42, time.Now()); err != nil {
		t.Fatal(err)
	}
	r, err := readSpendState(spendStatePath(41, 42))
	if err != nil || r.Validate() != nil || r.Outcome != jobspend.ReceiptNeverStarted {
		t.Fatalf("no-start receipt: %+v %v", r, err)
	}
	if err := admitJobSpend(&job); err == nil {
		t.Fatal("final admission replay")
	}
	if err := finalizeSpendState(41, 43, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(spendStatePath(41, 43)); !os.IsNotExist(err) {
		t.Fatalf("missing state fabricated: %v", err)
	}
}

func TestJobSpendRenewalRejectsForeignAndRetainsOriginalMeter(t *testing.T) {
	old, oldGet, oldPut := jobSpendStateDir, renewalGrantGet, renewalRequestPut
	jobSpendStateDir = t.TempDir()
	t.Cleanup(func() { jobSpendStateDir = old; renewalGrantGet = oldGet; renewalRequestPut = oldPut })
	capCents, capMicros := 100, int64(1_000_000)
	grant := jobspend.Grant{Scope: jobspend.Scope, JobID: 51, AttemptID: 52, CapMicros: &capMicros, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: 100_000}
	job := cloud.AgentJob{ID: 51, RunID: 52, MaxSpendCents: &capCents, SpendGrant: &grant}
	start := time.Now().Add(-time.Second)
	if err := beginJobSpend(&job, start); err != nil {
		t.Fatal(err)
	}
	original := job.SpendDeadline
	renewalRequestPut = func(_ context.Context, _, key, body string) error {
		if key != jobspend.RenewalKey(51, 52) {
			t.Fatalf("key %q", key)
		}
		var req jobspend.RenewalRequest
		if err := json.Unmarshal([]byte(body), &req); err != nil || req.Validate() != nil || req.StartedUnixNano != start.UnixNano() {
			t.Fatalf("request %+v %v", req, err)
		}
		return nil
	}
	next := grant
	next.Generation++
	next.ReservationMicros = 200_000
	renewalGrantGet = func(_ context.Context, _, key string) (string, error) {
		if key != jobspend.GrantKey(51, 52) {
			t.Fatalf("key %q", key)
		}
		b, _ := json.Marshal(next)
		return string(b), nil
	}
	next.AttemptID = 53
	if err := renewJobSpend(context.Background(), "unused", &job, time.Now()); err == nil || job.SpendDeadline != original {
		t.Fatalf("foreign renewed: %v", err)
	}
	next.AttemptID = 52
	next.ReservationMicros = 99_999
	if err := renewJobSpend(context.Background(), "unused", &job, time.Now()); err == nil || job.SpendDeadline != original {
		t.Fatalf("reduced renewed: %v", err)
	}
	next.ReservationMicros = 200_000
	if err := renewJobSpend(context.Background(), "unused", &job, time.Now()); err != nil {
		t.Fatal(err)
	}
	if job.SpendDeadline <= original {
		t.Fatal("funded deadline did not advance")
	}
	restarted := cloud.AgentJob{ID: 51, RunID: 52, MaxSpendCents: &capCents, SpendGrant: &grant}
	if err := beginJobSpend(&restarted, time.Now().Add(time.Hour)); err != nil || restarted.SpendDeadline != job.SpendDeadline {
		t.Fatalf("restart reset original anchor: %v", err)
	}
	r, err := readSpendState(spendStatePath(51, 52))
	if err != nil || r.StartedUnixNano != start.UnixNano() {
		t.Fatalf("journal anchor %+v: %v", r, err)
	}
	next.Generation = 1
	next.ReservationMicros = 100_000
	if err := renewJobSpend(context.Background(), "unused", &job, time.Now()); err == nil {
		t.Fatal("stale generation accepted")
	}
	if job.SpendDeadline <= original {
		t.Fatal("stale response reset funded deadline")
	}
}

func TestJobSpendFundedRenewalExtendsRealCommand(t *testing.T) {
	old, oldGet, oldPut := jobSpendStateDir, renewalGrantGet, renewalRequestPut
	jobSpendStateDir = t.TempDir()
	t.Cleanup(func() { jobSpendStateDir = old; renewalGrantGet = oldGet; renewalRequestPut = oldPut })
	capCents, capMicros := 100, int64(1_000_000)
	initial := jobspend.Grant{Scope: jobspend.Scope, JobID: 61, AttemptID: 62, CapMicros: &capMicros, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: 350}
	job := cloud.AgentJob{ID: 61, RunID: 62, MaxSpendCents: &capCents, SpendGrant: &initial}
	if err := beginJobSpend(&job, time.Now()); err != nil {
		t.Fatal(err)
	}
	first := job.SpendDeadline
	next := initial
	next.Generation = 2
	next.ReservationMicros = 1800
	renewalRequestPut = func(_ context.Context, _, key, body string) error {
		if key != jobspend.RenewalKey(61, 62) {
			t.Fatalf("renewal key: %s", key)
		}
		var req jobspend.RenewalRequest
		if err := json.Unmarshal([]byte(body), &req); err != nil || req.Validate() != nil {
			t.Fatalf("invalid renewal: %+v %v", req, err)
		}
		return nil
	}
	renewalGrantGet = func(_ context.Context, _, key string) (string, error) {
		if key != jobspend.GrantKey(61, 62) {
			t.Fatalf("grant key: %s", key)
		}
		b, _ := json.Marshal(next)
		return string(b), nil
	}
	var funded atomic.Int64
	funded.Store(first)
	stop := startJobSpendRenewals("unused", job, &funded)
	work, logs := t.TempDir(), t.TempDir()
	ei, err := runner.RunSingleJob(context.Background(), runner.SingleJobConfig{JobID: 61, Job: opsqueue.CommandJob{RunID: 62, Cmd: "sleep 0.65; touch finished", Dir: work, SetupPolicy: "none"}, WorkingDir: work, LogDir: logs, SkipProbes: true, SpendDeadline: func() time.Time { return time.Unix(0, funded.Load()) }, SampleInterval: 20 * time.Millisecond})
	stop()
	if err != nil || ei.ExitCode != 0 {
		t.Fatalf("funded command: %+v %v", ei, err)
	}
	if time.Now().UnixNano() <= first {
		t.Fatal("command did not outlive original reservation")
	}
	if err := finalizeSpendState(61, 62, time.Now()); err != nil {
		t.Fatal(err)
	}
	r, err := readSpendState(spendStatePath(61, 62))
	if err != nil || r.Validate() != nil || r.Grant.Generation != 2 || r.Outcome != jobspend.ReceiptMetered {
		t.Fatalf("final funded receipt: %+v %v", r, err)
	}
}

func TestJobSpendPrewarmPolicyNotInfrastructure(t *testing.T) {
	job := cloud.AgentJob{SpendDeadline: time.Unix(1, 0).UnixNano()}
	result := spendPrewarmResult(job, setupPrewarmResult{exitInfo: runner.ExitInfo{ExitCode: 124}, infraFailure: true})
	if result.failureReason != db.FailureReasonJobSpendCap || prewarmShouldTerminateAsInfra(result) {
		t.Fatalf("job cap retired unrelated queue: %+v", result)
	}
}

func TestJobSpendSupervisorHardCapSurvivesDisabledWatchdogs(t *testing.T) {
	start := time.Unix(1800000000, 0)
	st := newSupervisorState(cloud.SupervisorSettings{Disabled: true, InstanceSpendScope: "instance_total", InstanceMaxSpendCents: 100, InstanceSpendDeadlineUnixNano: start.Add(time.Hour).UnixNano()}, start)
	obs := supervisorObservation{phase: "running:2", agentAlive: true}
	if got := evaluateSupervisor(st, obs, start); got.fire {
		t.Fatalf("early termination: %+v", got)
	}
	got := evaluateSupervisor(st, obs, start.Add(time.Hour))
	if !got.fire || got.reason != db.TerminationReasonSpendCapReached {
		t.Fatalf("hard cap disabled: %+v", got)
	}
}
