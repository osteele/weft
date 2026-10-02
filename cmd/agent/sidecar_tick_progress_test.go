package main

import (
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
