package queueblock

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/blockkind"
	"github.com/osteele/weft/internal/db"
)

func TestJobDependenciesSatisfied(t *testing.T) {
	database := db.SetupTestDB(t)

	upstreamSucceeded, err := db.RecordJobStarting(database, "cool30", "/tmp/p", "cmd", "ok")
	if err != nil {
		t.Fatalf("RecordJobStarting ok: %v", err)
	}
	if err := db.RecordCompletionByID(database, upstreamSucceeded, 0, time.Now().Unix()); err != nil {
		t.Fatalf("RecordCompletionByID ok: %v", err)
	}

	upstreamFailed, err := db.RecordJobStarting(database, "cool30", "/tmp/p", "cmd", "fail")
	if err != nil {
		t.Fatalf("RecordJobStarting fail: %v", err)
	}
	if err := db.RecordCompletionByID(database, upstreamFailed, 1, time.Now().Unix()); err != nil {
		t.Fatalf("RecordCompletionByID fail: %v", err)
	}

	upstreamRunning, err := db.RecordJobStarting(database, "cool30", "/tmp/p", "cmd", "run")
	if err != nil {
		t.Fatalf("RecordJobStarting run: %v", err)
	}

	tests := []struct {
		name   string
		spec   string
		wantOK bool
	}{
		{name: "empty", spec: "", wantOK: true},
		{name: "success dependency satisfied", spec: strconv.FormatInt(upstreamSucceeded, 10), wantOK: true},
		{name: "success dependency waits on running", spec: strconv.FormatInt(upstreamRunning, 10), wantOK: false},
		{name: "success dependency rejects failed", spec: strconv.FormatInt(upstreamFailed, 10), wantOK: false},
		{name: "any dependency accepts failed", spec: strconv.FormatInt(upstreamFailed, 10) + ":any", wantOK: true},
		{name: "any dependency waits on running", spec: strconv.FormatInt(upstreamRunning, 10) + ":any", wantOK: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reason, ok := JobDependenciesSatisfied(database, ParseJobDependencies(tt.spec))
			if ok != tt.wantOK {
				t.Fatalf("ok = %v, want %v (reason %q)", ok, tt.wantOK, reason)
			}
			if !ok && !blockkind.IsJobDependencyReason(reason) {
				t.Fatalf("dependency blocker cannot be recognized by current-state hydration: %q", reason)
			}
		})
	}
}

func TestHydrateJobDependencyReasonRefreshesAfterParentCompletion(t *testing.T) {
	for _, allowFailure := range []bool{false, true} {
		t.Run(strconv.FormatBool(allowFailure), func(t *testing.T) {
			database := db.SetupTestDB(t)
			upstreamID, err := db.RecordJobStarting(database, "host-alpha", "/tmp/p", "cmd", "producer")
			if err != nil {
				t.Fatal(err)
			}
			spec := strconv.FormatInt(upstreamID, 10)
			exit := 0
			if allowFailure {
				spec += ":any"
				exit = 1
			}
			job := &db.Job{ID: 200, Status: db.StatusQueued, DepSpec: spec}
			HydrateWaitingOnJobDependencyReasons(database, []*db.Job{job})
			if !blockkind.IsJobDependencyReason(job.QueueBlockedReason) {
				t.Fatalf("running parent did not gate its consumer: %q", job.QueueBlockedReason)
			}
			if err := db.RecordCompletionByID(database, upstreamID, exit, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			HydrateWaitingOnJobDependencyReasons(database, []*db.Job{job})
			if job.QueueBlockedReason != "" || job.EffectiveStatus() != db.StatusQueued {
				t.Fatalf("resolved dependency left a blocker or changed job status: %+v", job)
			}
		})
	}
}

func TestPropagateTerminalDependencySkipsStrictDescendants(t *testing.T) {
	database := db.SetupTestDB(t)
	parentID, err := db.RecordJobStarting(database, "cool30", "/tmp/p", "false", "canary")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.RecordCompletionByID(database, parentID, 1, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	strictID, err := db.RecordQueued(database, "", "/tmp/p", "echo strict", "strict")
	if err != nil {
		t.Fatal(err)
	}
	anyID, err := db.RecordQueued(database, "", "/tmp/p", "echo any", "any")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET dep_spec = CASE id WHEN ? THEN ? WHEN ? THEN ? END WHERE id IN (?, ?)`,
		strictID, strconv.FormatInt(parentID, 10), anyID, strconv.FormatInt(parentID, 10)+":any", strictID, anyID); err != nil {
		t.Fatal(err)
	}

	skipped, err := PropagateTerminalDependencySkips(database)
	if err != nil {
		t.Fatal(err)
	}
	if len(skipped) != 1 || skipped[0] != strictID {
		t.Fatalf("skipped = %v, want [%d]", skipped, strictID)
	}
	strict, _ := db.GetJobByID(database, strictID)
	if strict.EffectiveStatus() != db.StatusSkipped || strict.FailureReason != db.FailureReasonDependencyFailed {
		t.Fatalf("strict = status %q failure %q", strict.EffectiveStatus(), strict.FailureReason)
	}
	any, _ := db.GetJobByID(database, anyID)
	if any.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("after-any status = %q, want queued", any.EffectiveStatus())
	}
}

func TestJobDependencyLookupFailureRemainsUnknownAndBlocked(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	reason, ready := JobDependenciesSatisfied(database, []JobDependency{{JobID: 42}})
	if ready || !strings.Contains(reason, "status unknown") || !blockkind.IsJobDependencyReason(reason) {
		t.Fatalf("lookup failure was treated as readiness or confirmed absence: ready=%v reason=%q", ready, reason)
	}
}
