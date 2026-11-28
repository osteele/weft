package main

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/jobspend"
)

// The fake executable is only the external object transport. Renewal uses the
// production r2PutContext -> exec.CommandContext path and its normal key.
func TestRenewalStopCancelsBlockedActualR2Transport(t *testing.T) {
	oldDir := jobSpendStateDir
	jobSpendStateDir = t.TempDir()
	t.Cleanup(func() { jobSpendStateDir = oldDir })
	bin := t.TempDir()
	gate := filepath.Join(bin, "started.fifo")
	if err := syscall.Mkfifo(gate, 0600); err != nil {
		t.Fatal(err)
	}
	script := `#!/bin/sh
 [ "$1" = rcat ] || exit 31
 [ "$2" = "r2:bucket/jobs/81/runs/82/rental-spend-renewal.json" ] || exit 32
 printf x > "$RENEWAL_GATE"
 exec sleep 60
`
	if err := os.WriteFile(filepath.Join(bin, "rclone"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("RENEWAL_GATE", gate)
	capCents, capMicros := 100, int64(1_000_000)
	grant := jobspend.Grant{Scope: jobspend.Scope, JobID: 81, AttemptID: 82, CapMicros: &capMicros, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: 15_000}
	job := cloud.AgentJob{ID: 81, RunID: 82, MaxSpendCents: &capCents, SpendGrant: &grant}
	if err := beginJobSpend(&job, time.Now()); err != nil {
		t.Fatal(err)
	}
	var funded atomic.Int64
	funded.Store(job.SpendDeadline)
	stop := startJobSpendRenewals("bucket", job, &funded)
	// Opening the FIFO waits for the actual rclone child to enter the PUT.
	reached := make(chan error, 1)
	go func() {
		f, err := os.OpenFile(gate, os.O_RDONLY, 0)
		if err == nil {
			var b [1]byte
			_, err = f.Read(b[:])
			_ = f.Close()
		}
		reached <- err
	}()
	select {
	case err := <-reached:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		stop()
		t.Fatal("renewal did not reach transport")
	}
	finished := make(chan struct{})
	go func() { stop(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("stop waited on blocked actual transport")
	}
	if funded.Load() != job.SpendDeadline {
		t.Fatal("cancelled transport extended credit")
	}
}
