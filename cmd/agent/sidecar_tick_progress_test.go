package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

func TestSidecarTickSharesProgressWithHeartbeatAndSupervisor(t *testing.T) {
	dir := t.TempDir()
	phase := filepath.Join(dir, "phase")
	if err := os.WriteFile(phase, []byte("setup:4"), 0o644); err != nil {
		t.Fatal(err)
	}
	progress := &sidecarProgress{hfBytes: func() int64 { return 0 }, dirs: [3]string{filepath.Join(dir, "missing"), filepath.Join(dir, "also-missing"), dir}}
	var emitted time.Time
	loop := &heartbeatSidecarLoop{
		parsed:            heartbeatSidecarArgs{PhaseFile: phase},
		markerPath:        filepath.Join(dir, "missing-marker"),
		authorizedEndPath: filepath.Join(dir, "missing-end"),
		supervisor:        newSupervisorState(cloud.SupervisorSettings{SetupStallSeconds: 600}, supervisorTestEpoch),
		progress:          progress,
		deps: supervisorTickDeps{
			parentAlive: func(int) bool { return true },
			emit:        func(_ bool, at time.Time) { emitted = at },
			fire:        func(supervisorVerdict) { t.Fatal("premature stall") },
		},
	}
	loop.tick(supervisorTestEpoch)
	if !emitted.IsZero() {
		t.Fatalf("initial progress = %v", emitted)
	}
	// Tick through intermediate intervals to avoid the pause reset.
	for step := heartbeatSidecarInterval; step < 5*time.Minute; step += heartbeatSidecarInterval {
		loop.tick(supervisorTestEpoch.Add(step))
	}
	if err := os.WriteFile(filepath.Join(dir, "work"), []byte("bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	at := supervisorTestEpoch.Add(5 * time.Minute)
	loop.tick(at)
	if !emitted.Equal(at) {
		t.Fatalf("heartbeat progress = %v, want %v", emitted, at)
	}
	for step := 5*time.Minute + heartbeatSidecarInterval; step <= 10*time.Minute; step += heartbeatSidecarInterval {
		loop.tick(supervisorTestEpoch.Add(step))
	}
	if !emitted.Equal(at) {
		t.Fatalf("no-growth heartbeat progress = %v, want %v", emitted, at)
	}
}

func TestSidecarRetainsAdoptedPublicationAcrossDeadlineUntilDrain(t *testing.T) {
	dir := t.TempDir()
	oldMarkerDir, oldGet := supervisorMarkerDir, graceR2Get
	supervisorMarkerDir = dir
	t.Cleanup(func() {
		supervisorMarkerDir = oldMarkerDir
		graceR2Get = oldGet
	})
	const jobID, attemptID = int64(91), int64(902)
	deadline := supervisorTestEpoch.Add(time.Minute)
	graceR2Get = func(_ context.Context, _ string, _ string) (string, error) {
		return "", errors.New("R2 unavailable after adoption")
	}
	markHedgeJobRetained(jobID, attemptID)

	phaseFile := filepath.Join(dir, "phase")
	if err := os.WriteFile(phaseFile, []byte("uploading:91"), 0o644); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	manager := newBGWorkManagerWithOptions(nil, true, 1, 4, nil)
	manager.stageRunner = func(*queuedPostJobWork) bool {
		close(started)
		<-release
		return true
	}
	defer manager.Close()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	if !manager.StartPostJobWork(context.Background(), postJobWork{
		jobID: jobID, runID: attemptID, retainedAttemptID: attemptID, workDir: t.TempDir(),
	}) {
		t.Fatal("publication work was not admitted")
	}
	<-started

	fires := 0
	loop := &heartbeatSidecarLoop{
		parsed:            heartbeatSidecarArgs{PhaseFile: phaseFile},
		markerPath:        filepath.Join(dir, "destroy-marker"),
		authorizedEndPath: filepath.Join(dir, "missing-end"),
		supervisor: newSupervisorState(cloud.SupervisorSettings{
			SpeculativeDeadlineUnix: deadline.Unix(),
		}, supervisorTestEpoch),
		progress: &sidecarProgress{hfBytes: func() int64 { return 0 }, dirs: [3]string{dir, dir, dir}},
		deps: supervisorTickDeps{
			parentAlive: func(int) bool { return true },
			emit:        func(bool, time.Time) {},
			fire:        func(supervisorVerdict) { fires++ },
		},
	}
	loop.tick(deadline)
	if fires != 0 {
		t.Fatal("sidecar terminated an adopted publication while bg work was in flight")
	}

	close(release)
	manager.Barrier()
	if _, err := os.Stat(hedgeRetainedAttemptMarkerPath(attemptID)); !os.IsNotExist(err) {
		t.Fatalf("publication drain retained attempt marker (stat error %v)", err)
	}
	if err := os.WriteFile(phaseFile, []byte("post_job_uploads_drained:91"), 0o644); err != nil {
		t.Fatal(err)
	}
	loop.tick(deadline.Add(heartbeatSidecarInterval))
	if fires != 1 {
		t.Fatalf("sidecar fires after publication drain = %d, want 1", fires)
	}
}

func TestOrdinaryReuseWorkSurvivesPriorHedgeDeadline(t *testing.T) {
	oldMarkerDir, oldGet := supervisorMarkerDir, graceR2Get
	supervisorMarkerDir = t.TempDir()
	t.Cleanup(func() {
		supervisorMarkerDir = oldMarkerDir
		graceR2Get = oldGet
	})
	graceR2Get = func(_ context.Context, _ string, _ string) (string, error) {
		return "", errors.New("ordinary attempt has no speculative authority grant")
	}
	const jobID, attemptID = int64(92), int64(903)
	markOrdinaryJobRetained(jobID, attemptID)
	now := supervisorTestEpoch.Add(time.Minute)
	state := newSupervisorState(cloud.SupervisorSettings{SpeculativeDeadlineUnix: now.Unix()}, supervisorTestEpoch)
	if verdict := evaluateSupervisor(state, supervisorObservation{
		agentAlive: true, phase: "running:92",
		hedgeRetained: hedgeRetainedForPhase("", "running:92", now),
	}, now); verdict.fire {
		t.Fatal("prior speculation deadline terminated ordinary reused work")
	}
	clearHedgeRetainedAttemptMarker(attemptID)
	clearHedgeJobRetained(jobID)
	if verdict := evaluateSupervisor(state, supervisorObservation{
		agentAlive: true, phase: "ready_for_next_job",
		hedgeRetained: hedgeRetainedForPhase("", "ready_for_next_job", now),
	}, now); !verdict.fire {
		t.Fatal("finished ordinary work left an indefinite retention hold")
	}
}
