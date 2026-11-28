package daemonapi

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func healthProtocolFixture() HealthSnapshot {
	now := time.Date(2026, 11, 16, 1, 0, 0, 0, time.UTC)
	age, duration := int64(time.Second), int64(2*time.Second)
	return HealthSnapshot{
		Version: HealthVersion, CapturedAt: now, Generation: 1,
		Source: &HealthSource{Kind: HealthSourceKind, PID: os.Getpid()},
		Loop: &HealthLoop{
			State: "working", ObservedAt: now.Add(-time.Second), AgeNS: &age,
			CurrentIteration: &HealthIteration{Number: 2, StartedAt: now.Add(-2 * time.Second), DurationNS: &duration},
		},
	}
}

func TestHealthRejectsContradictoryObservations(t *testing.T) {
	for name, corrupt := range map[string]func(*HealthSnapshot){
		"unsupported version":                  func(s *HealthSnapshot) { s.Version++ },
		"unknown source with observations":     func(s *HealthSnapshot) { s.Source = nil; s.UnknownReason = "unavailable" },
		"known source with unknown reason":     func(s *HealthSnapshot) { s.UnknownReason = "unavailable" },
		"working without current iteration":    func(s *HealthSnapshot) { s.Loop.CurrentIteration = nil },
		"waiting with current iteration":       func(s *HealthSnapshot) { s.Loop.State = "waiting" },
		"unknown age without reason":           func(s *HealthSnapshot) { s.Loop.AgeNS = nil },
		"negative duration":                    func(s *HealthSnapshot) { n := int64(-1); s.Loop.CurrentIteration.DurationNS = &n },
		"completed iteration without evidence": func(s *HealthSnapshot) { p := *s.Loop.CurrentIteration; s.Loop.LastCompletedIteration = &p },
		"current iteration behind completed": func(s *HealthSnapshot) {
			p := *s.Loop.CurrentIteration
			completed := s.CapturedAt
			p.CompletedAt = &completed
			s.Loop.LastCompletedIteration = &p
		},
	} {
		t.Run(name, func(t *testing.T) {
			snapshot := healthProtocolFixture()
			corrupt(&snapshot)
			if err := snapshot.Validate(); err == nil {
				t.Fatalf("accepted contradictory health observation: %+v", snapshot)
			}
		})
	}
}

func TestHealthRemainsReadableWithBothSQLPoolsClosed(t *testing.T) {
	database := db.SetupTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	socket := fmt.Sprintf("/tmp/weft-health-%d-%d.sock", os.Getpid(), time.Now().UnixNano())
	t.Cleanup(func() { _ = os.Remove(socket) })
	server, err := StartServerWithOptions(ctx, database, socket, ServerOptions{
		Health: func() HealthSnapshot {
			return HealthSnapshot{
				Version: HealthVersion, CapturedAt: time.Now(),
				Source:            &HealthSource{Kind: HealthSourceKind, PID: os.Getpid()},
				LoopUnknownReason: "no_loop_observation",
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	if server.scopedDatabase != nil {
		if err := server.scopedDatabase.Close(); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := DialHealth(ctx, socket)
	if err != nil {
		t.Fatalf("health became dependent on a closed SQL pool: %v", err)
	}
	if snapshot.Source == nil || snapshot.Source.PID != os.Getpid() || snapshot.Loop != nil || snapshot.LoopUnknownReason == "" {
		t.Fatalf("unobserved work became a fabricated healthy/idle loop: %+v", snapshot)
	}
}
