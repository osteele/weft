package agentdeploy

import (
	"testing"

	"github.com/osteele/weft/internal/sysload"
)

func TestGoListBudgetStretchesWithLoadUpToCap(t *testing.T) {
	if got := goListBudget(0.5); got != goListIdleBudget {
		t.Errorf("idle budget = %s, want %s", got, goListIdleBudget)
	}
	if got := goListBudget(0); got != goListIdleBudget {
		t.Errorf("unknown-load budget = %s, want %s", got, goListIdleBudget)
	}
	if got := goListBudget(3); got != 3*goListIdleBudget {
		t.Errorf("3x-loaded budget = %s, want %s", got, 3*goListIdleBudget)
	}
	want := goListIdleBudget * sysload.MaxBudgetFactor
	if got := goListBudget(1000); got != want {
		t.Errorf("capped budget = %s, want %s", got, want)
	}
}
