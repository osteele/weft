package main

import (
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/runner"
)

func TestMixedCheckpointSequenceRecordsEveryJobEarlyFailure(t *testing.T) {
	cfg := jobSequenceConfig{LogDir: t.TempDir()}
	jobs := []cloud.AgentJob{
		{ID: 31, AllocationCheckpoint: &dataplane.AllocationCheckpointSpec{ArtifactPath: "state.bin", HoldSeconds: 60}},
		{ID: 32, Command: "must-not-run"},
	}
	var result jobSequenceResult
	if !refuseMixedCheckpointSequence(jobs, cfg, &result) {
		t.Fatal("mixed checkpoint sequence was admitted")
	}
	if !result.AnyFailed || !result.AnyInfraFailed || !result.CheckpointControlled || len(result.FailedJobs) != 2 {
		t.Fatalf("mixed sequence outcomes were not fully recorded: %+v", result)
	}
	for _, job := range jobs {
		if reason := runner.ReadFailureReasonFile(runner.NewJobPaths(cfg.LogDir, job.ID).FailureReason); reason != db.FailureReasonError {
			t.Errorf("job %d failure reason = %q, want %q", job.ID, reason, db.FailureReasonError)
		}
	}
}

func TestLateCheckpointProducerIsRefusedAtAdmissionBoundary(t *testing.T) {
	cfg := jobSequenceConfig{LogDir: t.TempDir()}
	jobs := []cloud.AgentJob{
		{ID: 41, Command: "ordinary"},
		{ID: 42, AllocationCheckpoint: &dataplane.AllocationCheckpointSpec{ArtifactPath: "state.bin", HoldSeconds: 60}},
	}
	var result jobSequenceResult
	admitted := refuseLateCheckpointJobs(jobs, cfg, &result)
	if len(admitted) != 1 || admitted[0].ID != 41 {
		t.Fatalf("unexpected late admission: %+v", admitted)
	}
	if !result.AnyFailed || !result.AnyInfraFailed || len(result.FailedJobs) != 1 || result.FailedJobs[0] != 42 {
		t.Fatalf("late producer refusal missing failure outcome: %+v", result)
	}
	if reason := runner.ReadFailureReasonFile(runner.NewJobPaths(cfg.LogDir, 42).FailureReason); reason != db.FailureReasonError {
		t.Fatalf("late producer failure reason = %q, want %q", reason, db.FailureReasonError)
	}
}

func TestSingletonCheckpointProducerPassesSequenceIsolationBoundary(t *testing.T) {
	jobs := []cloud.AgentJob{{ID: 51, AllocationCheckpoint: &dataplane.AllocationCheckpointSpec{ArtifactPath: "state.bin", HoldSeconds: 60}}}
	var result jobSequenceResult
	if refuseMixedCheckpointSequence(jobs, jobSequenceConfig{}, &result) {
		t.Fatal("valid initial singleton producer was refused by the sequence isolation boundary")
	}
}
