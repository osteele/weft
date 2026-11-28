package db

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

// All identifiers in this file are synthetic. They intentionally do not name
// or edit the production launch, attempt, source, or financial-cap rows.

type launchingIdentityFixture struct {
	database   *sql.DB
	launchID   int64
	attemptID  int64
	jobID      int64
	providerID string
	label      string
	created    time.Time
}

func newLaunchingIdentityFixture(t *testing.T) *launchingIdentityFixture {
	t.Helper()
	database := setupTestDB(t)
	t.Cleanup(func() { database.Close() })
	launchID, err := CreateLaunch(database, &Launch{
		Status: LaunchStatusLaunching, Provider: string(cloud.ProviderVastai), GPUSpec: "synthetic-gpu",
	})
	if err != nil {
		t.Fatal(err)
	}
	created := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	f := &launchingIdentityFixture{
		database: database, launchID: launchID, providerID: "synthetic-launching-allocation",
		label: "weft/synthetic-launching-identity", created: created,
	}
	attemptID, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{
		BudgetID: 0, LaunchID: launchID, ReservationKey: f.label + "-key",
		Provider: string(cloud.ProviderVastai), Label: f.label, ProviderInstanceID: "",
		ReservationMicros: 0, HourlyRateMicros: 3_600_000, CreatedAt: created,
	})
	if err != nil {
		t.Fatal(err)
	}
	f.attemptID = attemptID
	if err := MarkRentalAttemptDispatched(database, attemptID, created.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *launchingIdentityFixture) addQueuedJob(t *testing.T) {
	t.Helper()
	jobID, err := RecordQueuedWithGPU(f.database, "", t.TempDir(), "echo synthetic", "synthetic-launching-identity", "")
	if err != nil {
		t.Fatal(err)
	}
	f.jobID = jobID
	if err := SetJobLaunchID(f.database, jobID, f.launchID); err != nil {
		t.Fatal(err)
	}
}

func (f *launchingIdentityFixture) proof(t *testing.T) LaunchingCreateIdentityProof {
	t.Helper()
	launch, err := GetLaunch(f.database, f.launchID)
	if err != nil {
		t.Fatal(err)
	}
	attempts, err := ListRentalCreateAttempts(f.database, RentalCreateAttemptFilter{LaunchID: f.launchID})
	if err != nil {
		t.Fatal(err)
	}
	return LaunchingCreateIdentityProof{
		ExpectedLaunch:     launch,
		ExpectedAttempts:   attempts,
		AttemptID:          f.attemptID,
		ProviderInstanceID: f.providerID,
	}
}

func TestApplyLaunchingCreateIdentityBindsExactCustody(t *testing.T) {
	f := newLaunchingIdentityFixture(t)
	applied, err := ApplyLaunchingCreateIdentity(context.Background(), f.database, f.proof(t))
	if err != nil || !applied {
		t.Fatalf("apply = %t, %v", applied, err)
	}
	launch, err := GetLaunch(f.database, f.launchID)
	if err != nil {
		t.Fatal(err)
	}
	if launch.Status != LaunchStatusLaunching || launch.ProviderInstanceID != f.providerID || launch.TerminationIntent != nil {
		t.Fatalf("launch projection = %+v", launch)
	}
	attempt, err := GetRentalCreateAttempt(f.database, f.attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if attempt.State != RentalAttemptAllocated || attempt.ProviderInstanceID != f.providerID ||
		!attempt.DestroySucceededAt.IsZero() || !attempt.AbsentObservedAt.IsZero() {
		t.Fatalf("attempt projection = %+v", attempt)
	}

	// The snapshot is now stale: a repeat must conflict, not rewrite.
	if applied, err := ApplyLaunchingCreateIdentity(context.Background(), f.database, f.proof(t)); applied || !errors.Is(err, ErrFailedCreateCustodyConflict) {
		t.Fatalf("repeat apply = %t, %v", applied, err)
	}
}

func TestApplyLaunchingIdentityRefusesRejectedCreate(t *testing.T) {
	f := newLaunchingIdentityFixture(t)
	if err := RecordRentalAttemptAllocation(f.database, f.attemptID, f.providerID); err != nil {
		t.Fatal(err)
	}
	if err := RecordRentalAttemptUnknown(f.database, f.attemptID, "provider contract rejected; cleanup remains owned"); err != nil {
		t.Fatal(err)
	}
	before := f.proof(t)
	applied, err := ApplyLaunchingCreateIdentity(t.Context(), f.database, before)
	if applied || !errors.Is(err, ErrFailedCreateCustodyConflict) {
		t.Fatalf("rejected allocation was adopted: applied=%t err=%v", applied, err)
	}
	after := f.proof(t)
	if !reflect.DeepEqual(after.ExpectedLaunch, before.ExpectedLaunch) ||
		!reflect.DeepEqual(after.ExpectedAttempts, before.ExpectedAttempts) {
		t.Fatal("refused adoption changed launching or cleanup custody")
	}
}

func TestLaunchingIdentityRecoveryDoesNotInventBootstrapAnchor(t *testing.T) {
	f := newLaunchingIdentityFixture(t)
	proof := f.proof(t)
	if proof.ExpectedLaunch.LaunchedAt != nil {
		t.Fatal("fixture already has a bootstrap anchor")
	}
	if applied, err := ApplyLaunchingCreateIdentity(t.Context(), f.database, proof); err != nil || !applied {
		t.Fatalf("apply = %t, %v", applied, err)
	}
	launch, err := GetLaunch(f.database, f.launchID)
	if err != nil {
		t.Fatal(err)
	}
	if launch.LaunchedAt != nil {
		t.Fatalf("identity-only recovery fabricated a bootstrap/funding clock: %d", *launch.LaunchedAt)
	}
}

func TestApplyLaunchingCreateIdentityRefusals(t *testing.T) {
	durableUnchanged := func(t *testing.T, f *launchingIdentityFixture) {
		t.Helper()
		launch, err := GetLaunch(f.database, f.launchID)
		if err != nil {
			t.Fatal(err)
		}
		if launch.ProviderInstanceID != "" || launch.Status != LaunchStatusLaunching || launch.TerminationIntent != nil {
			t.Fatalf("refused reconciliation mutated the launch: %+v", launch)
		}
		attempt, err := GetRentalCreateAttempt(f.database, f.attemptID)
		if err != nil {
			t.Fatal(err)
		}
		if attempt.ProviderInstanceID != "" || attempt.State != RentalAttemptReserved {
			t.Fatalf("refused reconciliation mutated the attempt: %+v", attempt)
		}
	}
	t.Run("terminal launch snapshot", func(t *testing.T) {
		f := newLaunchingIdentityFixture(t)
		proof := f.proof(t)
		proof.ExpectedLaunch.Status = LaunchStatusFailed
		if applied, err := ApplyLaunchingCreateIdentity(context.Background(), f.database, proof); applied || !errors.Is(err, ErrFailedCreateCustodyConflict) {
			t.Fatalf("apply = %t, %v", applied, err)
		}
		durableUnchanged(t, f)
	})
	t.Run("stale attempt snapshot", func(t *testing.T) {
		f := newLaunchingIdentityFixture(t)
		proof := f.proof(t)
		if _, err := f.database.Exec(`UPDATE rental_create_attempts SET last_error='synthetic concurrent change' WHERE id=?`, f.attemptID); err != nil {
			t.Fatal(err)
		}
		if applied, err := ApplyLaunchingCreateIdentity(context.Background(), f.database, proof); applied || !errors.Is(err, ErrFailedCreateCustodyConflict) {
			t.Fatalf("apply = %t, %v", applied, err)
		}
	})
	t.Run("execution evidence", func(t *testing.T) {
		f := newLaunchingIdentityFixture(t)
		f.addQueuedJob(t)
		if _, err := f.database.Exec(`UPDATE job_attempts SET start_time=? WHERE job_id=? AND launch_id=?`,
			time.Now().Unix(), f.jobID, f.launchID); err != nil {
			t.Fatal(err)
		}
		if applied, err := ApplyLaunchingCreateIdentity(context.Background(), f.database, f.proof(t)); applied || !errors.Is(err, ErrFailedCreateCustodyConflict) {
			t.Fatalf("apply = %t, %v", applied, err)
		}
		durableUnchanged(t, f)
	})
	t.Run("foreign attempt", func(t *testing.T) {
		f := newLaunchingIdentityFixture(t)
		proof := f.proof(t)
		proof.AttemptID = f.attemptID + 999
		if applied, err := ApplyLaunchingCreateIdentity(context.Background(), f.database, proof); applied || !errors.Is(err, ErrFailedCreateCustodyConflict) {
			t.Fatalf("apply = %t, %v", applied, err)
		}
		durableUnchanged(t, f)
	})
	t.Run("empty identity", func(t *testing.T) {
		f := newLaunchingIdentityFixture(t)
		proof := f.proof(t)
		proof.ProviderInstanceID = ""
		if applied, err := ApplyLaunchingCreateIdentity(context.Background(), f.database, proof); applied || !errors.Is(err, ErrFailedCreateCustodyConflict) {
			t.Fatalf("apply = %t, %v", applied, err)
		}
		durableUnchanged(t, f)
	})
}
