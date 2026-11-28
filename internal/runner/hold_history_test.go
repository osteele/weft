package runner

import (
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/oplog"
)

type loggedTransition struct {
	op       string
	jobID    int64
	detail   string
	duration int64
}

func captureQueueTransitions(t *testing.T) (*[]loggedTransition, *time.Time) {
	t.Helper()
	var got []loggedTransition
	now := time.Unix(1_000_000, 0)
	prevLog, prevClock := logQueueTransition, holdClock
	logQueueTransition = func(op string, jobID int64, _ string, opts ...oplog.Option) {
		var e oplog.Entry
		for _, opt := range opts {
			opt(&e)
		}
		got = append(got, loggedTransition{op: op, jobID: jobID, detail: e.Detail, duration: e.Duration})
	}
	holdClock = func() time.Time { return now }
	t.Cleanup(func() { logQueueTransition, holdClock = prevLog, prevClock })
	return &got, &now
}

// A held job's gate reasons, and how long it waited, remain on record after
// it starts; the live pending reason alone is erased at admission.
func TestHoldHistorySurvivesAdmission(t *testing.T) {
	got, now := captureQueueTransitions(t)
	s := NewState()
	const job = int64(7)

	s.AddPendingWithReason(job, "host load gate: 152% >= 130% ceiling (1-min loadavg / 12 cores)")
	*now = now.Add(time.Minute)
	s.SetPendingReason(job, "host load gate: 147% >= 130% ceiling (1-min loadavg / 12 cores)") // same gate, new measurement: not logged
	s.RequeuePendingWithReason(job, "ram gate: projected 30.0 GiB > 28.0 GiB target")
	s.SetPendingReason(job, "ram gate: projected 29.5 GiB > 28.0 GiB target") // same gate: not logged
	*now = now.Add(11 * time.Minute)

	if !s.AdmitRunningAttempt(job, 0, RunningJobState{}) {
		t.Fatal("admission refused")
	}
	if reason := s.PendingReason(job); reason != "" {
		t.Fatalf("live pending reason survived admission: %q", reason)
	}

	want := []loggedTransition{
		{op: "queue.held", jobID: job, detail: "host load gate: 152% >= 130% ceiling (1-min loadavg / 12 cores)"},
		{op: "queue.held", jobID: job, detail: "ram gate: projected 30.0 GiB > 28.0 GiB target"},
		{op: "queue.admitted", jobID: job, detail: "last hold: ram gate: projected 29.5 GiB > 28.0 GiB target", duration: (12 * time.Minute).Milliseconds()},
	}
	if len(*got) != len(want) {
		t.Fatalf("transitions = %+v, want %+v", *got, want)
	}
	for i := range want {
		if (*got)[i] != want[i] {
			t.Fatalf("transition %d = %+v, want %+v", i, (*got)[i], want[i])
		}
	}
}

// A job admitted without ever being held records no admission noise, and a
// held job removed without starting leaves nothing to report later.
func TestHoldHistoryOnlyForHeldAdmissions(t *testing.T) {
	got, _ := captureQueueTransitions(t)
	s := NewState()

	s.AddPending(1)
	if !s.AdmitRunningAttempt(1, 0, RunningJobState{}) {
		t.Fatal("admission refused")
	}

	s.AddPendingWithReason(2, "cpu gate: 80% + 40% > 100% target")
	s.RemovePending(2)
	s.AddPending(2)
	if !s.AdmitRunningAttempt(2, 0, RunningJobState{}) {
		t.Fatal("admission refused")
	}

	if len(*got) != 1 || (*got)[0].op != "queue.held" || (*got)[0].jobID != 2 {
		t.Fatalf("transitions = %+v, want only job 2's queue.held", *got)
	}
}

// Preparation-phase reasons are holds like any gate: each phase change is
// recorded, and admission reports the latest phase.
func TestHoldHistoryRecordsPreparationPhases(t *testing.T) {
	got, _ := captureQueueTransitions(t)
	s := NewState()
	const job, token = int64(5), int64(9)
	s.AddPending(job)
	if !s.BeginPreparing(job, PreparingJobState{Token: token, Phase: PreparationPhaseCustody}) {
		t.Fatal("preparation refused")
	}
	for _, step := range []struct{ phase, reason string }{
		{PreparationPhaseCustody, "post-job custody gate: waiting for prior publication"},
		{PreparationPhaseStaging, "staging gate: materializing source"},
		{PreparationPhaseReady, "ready gate: inputs staged"},
	} {
		if !s.SetPreparingPhase(job, token, step.phase, step.reason) {
			t.Fatalf("phase %s refused", step.phase)
		}
	}
	if !s.AdmitRunningAttempt(job, token, RunningJobState{}) {
		t.Fatal("admission refused")
	}
	var ops []string
	for _, tr := range *got {
		ops = append(ops, tr.op+"|"+tr.detail)
	}
	want := []string{
		"queue.held|post-job custody gate: waiting for prior publication",
		"queue.held|staging gate: materializing source",
		"queue.held|ready gate: inputs staged",
		"queue.admitted|last hold: ready gate: inputs staged",
	}
	if strings.Join(ops, "\n") != strings.Join(want, "\n") {
		t.Fatalf("transitions:\n%s\nwant:\n%s", strings.Join(ops, "\n"), strings.Join(want, "\n"))
	}
}

// Every add of a job starts a fresh hold history: queue.admitted reports only
// the holds observed since the latest add, so no add (duplicate, replacement,
// or after a restart) is charged with an earlier hold's wait.
func TestHoldHistoryResetsOnEveryAdd(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(s *State, job int64)
	}{
		{"held pending job", func(s *State, job int64) {
			s.AddPendingWithReason(job, "ram gate: projected 30.0 GiB > 28.0 GiB target")
		}},
		{"recovered interrupted preparation", func(s *State, job int64) {
			s.AddPending(job)
			if !s.BeginPreparing(job, PreparingJobState{RunID: 1, Token: 3, Phase: PreparationPhaseStaging}) {
				panic("preparation refused")
			}
			s.RecoverInterruptedPreparations()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, now := captureQueueTransitions(t)
			s := NewState()
			const job = int64(11)
			tc.setup(s, job)
			*now = now.Add(10 * time.Minute)
			s.mu.Lock()
			s.ResetHoldLocked(job) // an add of the job
			s.mu.Unlock()
			*now = now.Add(time.Minute)
			s.SetPendingReason(job, "ram gate: projected 29.0 GiB > 28.0 GiB target")
			*now = now.Add(2 * time.Minute)
			if !s.AdmitRunningAttempt(job, 0, RunningJobState{}) {
				t.Fatal("admission refused")
			}
			last := (*got)[len(*got)-1]
			want := loggedTransition{op: "queue.admitted", jobID: job, detail: "last hold: ram gate: projected 29.0 GiB > 28.0 GiB target", duration: (2 * time.Minute).Milliseconds()}
			if last != want {
				t.Fatalf("admission = %+v, want %+v; transitions=%+v", last, want, *got)
			}
			if (*got)[0].op != "queue.held" {
				t.Fatalf("earlier hold not retained in queue.held: %+v", *got)
			}
		})
	}
}
