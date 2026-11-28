package main

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestSupervisorPhaseStallProgress(t *testing.T) {
	const threshold = 10 * time.Minute
	for _, phase := range []string{"setup:42", "staging:42", "gpu_warmup:42"} {
		t.Run(phase, func(t *testing.T) {
			st := newSupervisorState(cloud.SupervisorSettings{SetupStallSeconds: 600, StagingSeconds: 600}, supervisorTestEpoch)
			var last time.Time
			for at := time.Duration(0); at <= 3*threshold; at += heartbeatSidecarInterval {
				now := supervisorTestEpoch.Add(at)
				if at > 0 && at%(5*time.Minute) == 0 {
					last = now
				}
				if got := evaluateSupervisor(st, supervisorObservation{phase: phase, agentAlive: true, progressAt: last}, now); got.fire {
					t.Fatalf("fired despite progress at %v: %+v", at, got)
				}
			}
			for at := 3*threshold + heartbeatSidecarInterval; at <= 4*threshold; at += heartbeatSidecarInterval {
				got := evaluateSupervisor(st, supervisorObservation{phase: phase, agentAlive: true, progressAt: last}, supervisorTestEpoch.Add(at))
				if at < 4*threshold && got.fire {
					t.Fatalf("fired early at %v", at)
				}
				if at == 4*threshold && (!got.fire || got.reason != db.TerminationReasonPhaseStall) {
					t.Fatalf("at threshold: %+v", got)
				}
			}
		})
	}
}

func TestSupervisorStartingIgnoresProgress(t *testing.T) {
	st := newSupervisorState(cloud.SupervisorSettings{StartingSeconds: 600}, supervisorTestEpoch)
	for at := time.Duration(0); at <= 10*time.Minute; at += heartbeatSidecarInterval {
		got := evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: true, progressAt: supervisorTestEpoch.Add(at)}, supervisorTestEpoch.Add(at))
		if got.fire != (at == 10*time.Minute) {
			t.Fatalf("at %v: %+v", at, got)
		}
	}
}
