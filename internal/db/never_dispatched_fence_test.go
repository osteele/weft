package db

import (
	"errors"
	"testing"
	"time"
)

// A never-dispatched settlement and a create reservation exclude each other:
// a reservation refuses a terminal launch, and the settlement refuses a launch
// that has any create attempt.
func TestNeverDispatchedSettlementFencesCreateReservation(t *testing.T) {
	database := SetupTestDB(t)
	attempt := func(launchID int64, key string) *RentalCreateAttempt {
		return &RentalCreateAttempt{LaunchID: launchID, ReservationKey: key, Label: "weft/i" + key, Provider: "vastai", HourlyRateMicros: 100_000, CreatedAt: time.Now()}
	}
	settle := LaunchTerminalTransition{Status: LaunchStatusFailed, TerminationReason: TerminationReasonInfraFailure, RequireNoCreateAttempt: true}

	settled, err := CreateLaunch(database, &Launch{Status: LaunchStatusLaunching, Provider: "vastai", GPUSpec: "RTX 3060"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyLaunchTerminalTransition(database, settled, settle); err != nil {
		t.Fatalf("settle a launch with no attempt: %v", err)
	}
	if _, err := ReserveRentalCreateAttempt(database, attempt(settled, "late")); !errors.Is(err, ErrLaunchTerminal) {
		t.Fatalf("reservation for a settled launch = %v, want ErrLaunchTerminal", err)
	}

	raced, err := CreateLaunch(database, &Launch{Status: LaunchStatusLaunching, Provider: "vastai", GPUSpec: "RTX 3060"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReserveRentalCreateAttempt(database, attempt(raced, "first")); err != nil {
		t.Fatalf("reserve before settlement: %v", err)
	}
	if _, err := ApplyLaunchTerminalTransition(database, raced, settle); !errors.Is(err, ErrCreateAttemptAppeared) {
		t.Fatalf("settlement after a reservation = %v, want ErrCreateAttemptAppeared", err)
	}
	launch, err := GetLaunch(database, raced)
	if err != nil {
		t.Fatal(err)
	}
	if launch.Status != LaunchStatusLaunching {
		t.Fatalf("refused settlement changed the launch to %q", launch.Status)
	}
}
