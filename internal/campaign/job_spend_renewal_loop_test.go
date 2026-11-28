package campaign

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/jobspend"
)

type renewalLoopObjects struct {
	mu        sync.Mutex
	request   []byte
	published chan jobspend.Grant
}

func (s *renewalLoopObjects) get(context.Context, string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.request...), nil
}

func (s *renewalLoopObjects) put(ctx context.Context, _ string, data []byte) error {
	var grant jobspend.Grant
	if err := json.Unmarshal(data, &grant); err != nil {
		return err
	}
	select {
	case s.published <- grant:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *renewalLoopObjects) observe(t *testing.T, grant jobspend.Grant, started time.Time, elapsed time.Duration) {
	t.Helper()
	micros, err := jobspend.Charge(grant.HourlyRateMicros, elapsed)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(jobspend.RenewalRequest{Grant: grant, StartedUnixNano: started.UnixNano(), ObservedUnixNano: started.Add(elapsed).UnixNano(), Micros: micros})
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.request = data
	s.mu.Unlock()
}

func TestRenewalLoopExtendsBudgetLimitedGrantAcrossOriginalDeadline(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo funded", "short renewable grant", "")
	if err != nil {
		t.Fatal(err)
	}
	capCents := 1
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
		t.Fatal(err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", CostPerHourCents: 360})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, launchID, "short-renewal-loop-fixture"); err != nil {
		t.Fatal(err)
	}
	attemptID, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.BeginJobRentalAdmission(database, jobID, attemptID); err != nil {
		t.Fatal(err)
	}
	initial, err := db.AuthorizeJobRentalSpend(database, jobID, attemptID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkJobRentalAdmissionOffered(database, jobID, attemptID); err != nil {
		t.Fatal(err)
	}
	originalDuration := time.Duration(initial.ReservationMicros * int64(time.Hour) / initial.HourlyRateMicros)
	if originalDuration <= 0 || originalDuration >= time.Minute {
		t.Fatalf("fixture funding window = %s, want positive sub-minute share", originalDuration)
	}
	started := time.Unix(1800000000, 0)
	objects := &renewalLoopObjects{published: make(chan jobspend.Grant, 2)}
	objects.observe(t, *initial, started, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	ticks := make(chan time.Time)
	done := make(chan struct{})
	go func() { defer close(done); runJobSpendRenewalLoop(ctx, database, objects, ticks) }()
	t.Cleanup(func() { cancel(); <-done })
	receive := func() jobspend.Grant {
		t.Helper()
		select {
		case grant := <-objects.published:
			return grant
		case <-time.After(10 * time.Second):
			t.Fatal("independent funding loop did not publish a committed grant")
			return jobspend.Grant{}
		}
	}
	second := receive()
	if err := initial.ValidateRenewal(second); err != nil {
		t.Fatal(err)
	}
	elapsed := originalDuration + time.Millisecond
	charge, err := jobspend.Charge(second.HourlyRateMicros, elapsed)
	if err != nil {
		t.Fatal(err)
	}
	if charge <= initial.ReservationMicros || charge >= second.ReservationMicros {
		t.Fatalf("fixture charge %d not between original %d and renewed %d funding", charge, initial.ReservationMicros, second.ReservationMicros)
	}
	objects.observe(t, second, started, elapsed)
	select {
	case ticks <- started.Add(elapsed):
	case <-time.After(10 * time.Second):
		t.Fatal("funding service did not accept its next independent tick")
	}
	third := receive()
	if err := second.ValidateRenewal(third); err != nil {
		t.Fatal(err)
	}
	if third.Generation != second.Generation+1 || third.ReservationMicros <= charge {
		t.Fatalf("grant did not sustain the same attempt beyond original funding: %+v", third)
	}
	saved, err := db.JobRentalGrantGeneration(database, attemptID, third.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if saved.ReservationMicros != third.ReservationMicros || third.CapMicros == nil || *third.CapMicros != 10000 {
		t.Fatalf("published authority differs from committed full-cap ledger: saved=%+v grant=%+v", saved, third)
	}
}
