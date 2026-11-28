package cmd

import (
	"context"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemonapi"
	"github.com/osteele/weft/internal/orchestration"
)

func TestDaemonHealthIterationTransitionsAndFreshness(t *testing.T) {
	base := time.Date(2026, 11, 16, 1, 0, 0, 0, time.UTC)
	recorder := newDaemonHealthRecorder(daemonapi.DaemonInfo{PID: 42, Version: "test"})
	initial := recorder.snapshotAt(base)
	if err := initial.Validate(); err != nil || initial.Loop != nil || initial.LoopUnknownReason == "" {
		t.Fatalf("first unobserved iteration is not unknown: %+v err=%v", initial, err)
	}
	recorder.startIteration(1, base)
	working := recorder.snapshotAt(base.Add(3 * time.Second))
	if err := working.Validate(); err != nil || working.Loop.State != "working" || working.Loop.LastCompletedIteration != nil || *working.Loop.CurrentIteration.DurationNS != int64(3*time.Second) {
		t.Fatalf("working iteration observations: %+v err=%v", working, err)
	}
	recorder.finishIteration(base.Add(4 * time.Second))
	waiting := recorder.snapshotAt(base.Add(6 * time.Second))
	if err := waiting.Validate(); err != nil || waiting.Loop.State != "waiting" || waiting.Loop.CurrentIteration != nil || *waiting.Loop.AgeNS != int64(2*time.Second) || *waiting.Loop.LastCompletedIteration.DurationNS != int64(4*time.Second) {
		t.Fatalf("completed iteration lost its observation age: %+v err=%v", waiting, err)
	}
	recorder.startIteration(2, base.Add(7*time.Second))
	next := recorder.snapshotAt(base.Add(8 * time.Second))
	if err := next.Validate(); err != nil || next.Loop.CurrentIteration.Number != 2 || next.Loop.LastCompletedIteration.Number != 1 || *next.Loop.CurrentIteration.DurationNS != int64(time.Second) || next.Generation <= waiting.Generation {
		t.Fatalf("current work replaced its preceding completion: %+v err=%v", next, err)
	}
}

func TestDaemonHealthClockReversalRemainsUnknown(t *testing.T) {
	base := time.Date(2026, 11, 16, 1, 0, 0, 0, time.UTC)
	recorder := newDaemonHealthRecorder(daemonapi.DaemonInfo{PID: 42})
	recorder.startIteration(1, base)
	snapshot := recorder.snapshotAt(base.Add(-time.Second))
	if err := snapshot.Validate(); err != nil {
		t.Fatal(err)
	}
	if snapshot.Loop.AgeNS != nil || snapshot.Loop.AgeUnknownReason == "" || snapshot.Loop.CurrentIteration.DurationNS != nil || snapshot.Loop.CurrentIteration.DurationUnknownReason == "" {
		t.Fatalf("reversed clock became a fabricated zero age/duration: %+v", snapshot)
	}
}

func TestDaemonHealthIncludesBlockedWakeObservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	recorder := newDaemonHealthRecorder(daemonapi.DaemonInfo{PID: 42})
	entered := make(chan struct{})
	loop := daemonAutopilotLoop{
		backstop: time.Minute, now: time.Now, health: recorder,
		runPass: func(_ context.Context, pass int, mode orchestration.PassMode) daemonPassResult {
			return daemonTestPass(pass, mode, nil)
		},
		readSnapshot: func(ctx context.Context) (autopilotWakeSnapshot, error) {
			close(entered)
			<-ctx.Done()
			return autopilotWakeSnapshot{}, ctx.Err()
		},
		wait: func(_ context.Context, p autopilotWaitParams) (autopilotWakeSnapshot, autopilotWakeReason) {
			return p.baseline, autopilotWakeDone
		},
		emit: func(daemonPassResult, time.Duration) {},
	}
	finished := make(chan struct{})
	go func() { loop.run(ctx, autopilotWakeSnapshot{}); close(finished) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("daemon did not enter its wake observation")
	}
	snapshot := recorder.snapshot()
	if err := snapshot.Validate(); err != nil || snapshot.Loop.State != "working" || snapshot.Loop.CurrentIteration == nil || snapshot.Loop.LastCompletedIteration != nil {
		t.Fatalf("blocked wake observation was misreported as a completed iteration: %+v err=%v", snapshot, err)
	}
	cancel()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("canceled daemon observation did not finish")
	}
}
