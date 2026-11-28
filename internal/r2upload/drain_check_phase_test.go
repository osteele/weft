package r2upload

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"
)

func checkPhaseStats(checks, transfers, bytes int64) string {
	return `{"level":"notice","msg":"","stats":{"bytes":` + strconv.FormatInt(bytes, 10) +
		`,"checks":` + strconv.FormatInt(checks, 10) + `,"transfers":` + strconv.FormatInt(transfers, 10) + `}}`
}

// Checks may complete well before any payload transfer starts. A quiet gap
// longer than StallTimeout in that phase must still use the bounded initial
// timeout; once bytes/files transfer, the shorter mid-transfer watchdog applies.
func TestDrainCheckOnlyProgressDoesNotStartMidTransferWatchdog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		proc := newStubProcess([]scriptedLine{
			{delay: 5 * time.Millisecond, text: checkPhaseStats(1, 0, 0)},
			{delay: 55 * time.Millisecond, text: checkPhaseStats(2, 0, 0)},
			{delay: 5 * time.Millisecond, text: checkPhaseStats(2, 1, 1<<20)},
		}, 5*time.Millisecond, nil)
		result := Drain(context.Background(), Options{
			Source: "/tmp/source", DestRemote: "r2:bucket/key", TotalBytes: 1 << 20,
			Runner: &stubRunner{proc: proc}, StallTimeout: 30 * time.Millisecond,
			InitialStallTimeout: 150 * time.Millisecond, HeartbeatTimeout: time.Second,
			TickInterval: 5 * time.Millisecond, MaxDrain: time.Second,
		})
		if result.Status != StatusOK {
			t.Fatalf("Drain status=%q reason=%q; check-only preparation should not trigger mid-transfer stall", result.Status, result.Reason)
		}
	})
}

// If check/listing activity stops before any transfer starts, it remains
// bounded by InitialStallTimeout rather than being allowed indefinitely.
func TestDrainCheckOnlyStallRemainsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		proc := newStubProcess([]scriptedLine{
			{delay: 5 * time.Millisecond, text: checkPhaseStats(1, 0, 0)},
		}, 0, nil)
		result := Drain(context.Background(), Options{
			Source: "/tmp/source", DestRemote: "r2:bucket/key", TotalBytes: 1 << 20,
			Runner: &stubRunner{proc: proc}, StallTimeout: 20 * time.Millisecond,
			InitialStallTimeout: 70 * time.Millisecond, HeartbeatTimeout: time.Second,
			TickInterval: 5 * time.Millisecond, MaxDrain: time.Second,
		})
		if result.Status != StatusStalled || result.StallKind != StallKindNeverStarted {
			t.Fatalf("Drain status=%q stall=%q reason=%q, want bounded never-started stall", result.Status, result.StallKind, result.Reason)
		}
	})
}

// Once an actual payload transfer has begun, a real lack of subsequent
// transfer progress continues to fail under the short mid-transfer limit.
func TestDrainPayloadTransferStallRemainsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		proc := newStubProcess([]scriptedLine{
			{delay: 5 * time.Millisecond, text: checkPhaseStats(1, 1, 1<<20)},
		}, 0, nil)
		result := Drain(context.Background(), Options{
			Source: "/tmp/source", DestRemote: "r2:bucket/key", TotalBytes: 2 << 20,
			Runner: &stubRunner{proc: proc}, StallTimeout: 35 * time.Millisecond,
			InitialStallTimeout: time.Second, HeartbeatTimeout: time.Second,
			TickInterval: 5 * time.Millisecond, MaxDrain: time.Second,
		})
		if result.Status != StatusStalled || result.StallKind != StallKindMidTransfer {
			t.Fatalf("Drain status=%q stall=%q reason=%q, want bounded mid-transfer stall", result.Status, result.StallKind, result.Reason)
		}
	})
}
