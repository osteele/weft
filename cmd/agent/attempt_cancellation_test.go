package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/runner"
)

func awaitAgentOwnedFile(t *testing.T, name string) {
	t.Helper()
	until := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(name); err == nil {
			return
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if time.Now().After(until) {
			t.Fatalf("owned transfer never produced %s", name)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestNativeCancellationStopsHFBeforeBlockedAcknowledgment(t *testing.T) {
	fixture := makeNativeHFTransferFixture(t, 737, 738)
	work, ready, stopped := fixture.job.Dir, fixture.ready, fixture.stopped
	previousList, previousGet, previousPut, previousDelete := graceR2List, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() {
		graceR2List, graceR2Get, graceR2Put, graceR2Delete = previousList, previousGet, previousPut, previousDelete
	})
	const runID = int64(738)
	payload, err := json.Marshal(controlplane.GraceCancelAttemptsRequest{AttemptIDs: []int64{runID}})
	if err != nil {
		t.Fatal(err)
	}
	var requested atomic.Bool
	ackStarted, releaseAck := make(chan struct{}), make(chan struct{})
	var ackOnce, releaseOnce sync.Once
	graceR2List = func(context.Context, string, string) ([]string, error) {
		if requested.Load() {
			return []string{"cancel.json"}, nil
		}
		return nil, nil
	}
	graceR2Get = func(context.Context, string, string) (string, error) { return string(payload), nil }
	graceR2Put = func(ctx context.Context, _, _, _ string) error {
		ackOnce.Do(func() { close(ackStarted) })
		select {
		case <-releaseAck:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
	graceR2Delete = func(context.Context, string, string) error { return nil }
	execCtx, stop := watchAttemptCancellation(context.Background(), func(ctx context.Context, observed func()) bool {
		canceled, _ := drainGraceCancelAttemptRequests(ctx, "fixture", 737, func(id int64) {
			if id == runID {
				observed()
			}
		})
		_, present := canceled[runID]
		return present
	})
	done := make(chan setupPrewarmResult, 1)
	joined := false
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseAck) })
		stop()
		if !joined {
			select {
			case <-done:
			case <-time.After(runner.DefaultKillGrace + 5*time.Second):
				t.Error("HF owner did not join")
			}
		}
	})
	cfg := jobSequenceConfig{LogDir: t.TempDir()}
	go func() {
		done <- runSetupPrewarmWithSpend(execCtx, fixture.job, cfg, work, false, nil)
	}()
	awaitAgentOwnedFile(t, ready)
	requested.Store(true)
	select {
	case <-ackStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("cancel request was not consumed")
	}
	select {
	case result := <-done:
		joined = true
		if result.ok || result.err == nil || result.exitInfo.ExitCode != 143 {
			t.Fatalf("canceled real HF transfer: %+v", result)
		}
	case <-time.After(runner.DefaultKillGrace + 5*time.Second):
		t.Fatal("HF kept running behind acknowledgment I/O")
	}
	if _, err := os.Stat(stopped); err != nil {
		t.Fatalf("HF did not receive owned TERM grace: %v", err)
	}
}

func TestCancelDrainPreservesPositiveEvidenceAcrossReadFailure(t *testing.T) {
	oldList, oldGet, oldPut, oldDelete := graceR2List, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() { graceR2List, graceR2Get, graceR2Put, graceR2Delete = oldList, oldGet, oldPut, oldDelete })
	readFailure := errors.New("request object unavailable")
	graceR2List = func(context.Context, string, string) ([]string, error) {
		return []string{"unavailable.json", "positive.json"}, nil
	}
	graceR2Get = func(_ context.Context, _, key string) (string, error) {
		if filepath.Base(key) == "unavailable.json" {
			return "", readFailure
		}
		return `{"attempt_ids":[739]}`, nil
	}
	graceR2Put = func(context.Context, string, string, string) error { return nil }
	graceR2Delete = func(context.Context, string, string) error { return nil }
	var observed int64
	canceled, err := drainGraceCancelAttemptRequests(context.Background(), "fixture", 737, func(id int64) { observed = id })
	if !errors.Is(err, readFailure) {
		t.Fatalf("lost unavailable-source diagnostic: %v", err)
	}
	if _, ok := canceled[739]; !ok || observed != 739 {
		t.Fatalf("positive cancellation was discarded: %v observed=%d", canceled, observed)
	}
}
