package ops

import (
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestJobRAMReservationKBUsesLargestSignal(t *testing.T) {
	declaredGB := 30
	predictedKB := float64(40 * 1024 * 1024)
	job := &db.Job{
		CLIResourceOverrides: &db.CLIResourceOverrides{CPUMemGB: &declaredGB},
		PlacementMeta:        &db.PlacementMeta{PredictedRSSUpperKB: &predictedKB},
	}
	if got, want := jobRAMReservationKB(job), int64(40*1024*1024); got != want {
		t.Fatalf("jobRAMReservationKB = %d, want %d", got, want)
	}

	predictedKB = float64(16 * 1024 * 1024)
	if got, want := jobRAMReservationKB(job), int64(32*1024*1024); got != want {
		t.Fatalf("jobRAMReservationKB = %d, want declared 30 GiB + 2 GiB headroom = %d", got, want)
	}

	hostCapacityGB := 32
	capacityOnly := &db.Job{
		CLIResourceOverrides: &db.CLIResourceOverrides{HostMemGB: &hostCapacityGB},
	}
	if got := jobRAMReservationKB(capacityOnly); got != 0 {
		t.Fatalf("capacity-only reservation = %d, want 0", got)
	}

	capacityOnly.PlacementMeta = &db.PlacementMeta{PredictedRSSUpperKB: &predictedKB}
	if got, want := jobRAMReservationKB(capacityOnly), int64(16*1024*1024); got != want {
		t.Fatalf("capacity-only reservation with prediction = %d, want %d", got, want)
	}
}
