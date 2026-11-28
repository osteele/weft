package cmd

import (
	"errors"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// A retry replays the job's submitted intent: after `weft restart` the
// persisted --distinct-group still keeps the job off a machine another member
// holds, and still lets it run anywhere else.
func TestRestartKeepsDistinctGroupEnforced(t *testing.T) {
	database := db.SetupTestDB(t)
	const group = "exp596/target-a"

	memberID, err := db.RecordQueued(database, "", t.TempDir(), "python session.py", "group member")
	if err != nil {
		t.Fatalf("RecordQueued member: %v", err)
	}
	if err := db.SetJobCLIResourceOverrides(database, memberID, &db.CLIResourceOverrides{DistinctGroup: group}); err != nil {
		t.Fatalf("SetJobCLIResourceOverrides member: %v", err)
	}
	memberMachine, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", MachineID: "49863", GPUSpec: "A100"})
	if err != nil {
		t.Fatalf("CreateLaunch member: %v", err)
	}
	if err := db.ClaimJobForLaunch(database, memberID, memberMachine); err != nil {
		t.Fatalf("member claim: %v", err)
	}

	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python session.py", "retried member")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	maxTime := 1800
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{DistinctGroup: group, MaxTimeSeconds: &maxTime}); err != nil {
		t.Fatalf("SetJobCLIResourceOverrides: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusFailed); err != nil {
		t.Fatalf("CreateAttempt initial: %v", err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		WallTimeSeconds: 1800,
		Source:          staticSubmittedSourcePin(t, database),
	}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}
	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob: %v", err)
	}

	retried, err := db.GetJobByID(database, jobID)
	if err != nil || retried == nil {
		t.Fatalf("GetJobByID: %+v %v", retried, err)
	}
	if got := retried.RequestedDistinctGroup(); got != group {
		t.Fatalf("retried job distinct group = %q, want %q", got, group)
	}
	sameMachine, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", MachineID: "49863", GPUSpec: "A100"})
	if err != nil {
		t.Fatalf("CreateLaunch same machine: %v", err)
	}
	if err := db.ClaimJobForLaunch(database, jobID, sameMachine); !errors.Is(err, db.ErrDistinctGroupMachineConflict) {
		t.Fatalf("retried job onto the member's machine: err = %v, want ErrDistinctGroupMachineConflict", err)
	}
	otherMachine, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", MachineID: "140870", GPUSpec: "A100"})
	if err != nil {
		t.Fatalf("CreateLaunch other machine: %v", err)
	}
	if err := db.ClaimJobForLaunch(database, jobID, otherMachine); err != nil {
		t.Fatalf("retried job onto a free machine: %v", err)
	}
}
