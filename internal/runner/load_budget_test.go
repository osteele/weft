package runner

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/sysload"
)

// wb397: a setup timeout the job or config chose is an explicit budget. The
// torch preflight never lengthens it, however loaded the host is; only the
// code default stretches, and only up to the shared cap.
func TestTorchPreflightDeadlineKeepsExplicitShorterBudget(t *testing.T) {
	dir := t.TempDir()

	if got := torchPreflightDeadline(dir, "python train.py", 5*time.Second); got != 5*time.Second {
		t.Fatalf("explicit 5s setup timeout = %s, want 5s unchanged", got)
	}
}

func TestTorchPreflightDeadlineDefaultIsBoundedByTheLoadCap(t *testing.T) {
	dir := t.TempDir()

	got := torchPreflightDeadline(dir, "python train.py", 0)

	if got < torchPreflightTimeout || got > torchPreflightTimeout*sysload.MaxBudgetFactor {
		t.Fatalf("default preflight deadline = %s, want within [%s, %s]",
			got, torchPreflightTimeout, torchPreflightTimeout*sysload.MaxBudgetFactor)
	}
}

func TestNvidiaSmiBudgetIsBoundedByTheLoadCap(t *testing.T) {
	got := nvidiaSmiBudget()

	if got < nvidiaSmiTimeout || got > nvidiaSmiTimeout*sysload.MaxBudgetFactor {
		t.Fatalf("nvidia-smi budget = %s, want within [%s, %s]",
			got, nvidiaSmiTimeout, nvidiaSmiTimeout*sysload.MaxBudgetFactor)
	}
}
