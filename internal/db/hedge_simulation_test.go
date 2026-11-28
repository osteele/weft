package db

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// Enumerate every order of three physical command starts, a reconciliation,
// and an observer outage. Assertions use the simulator's independent clock and
// execution observations, not the implementation's authority predicates.
func TestHedgeExhaustiveExecutionAndObserverEventOrders(t *testing.T) {
	var orders [][]int
	var permute func([]int, []int)
	permute = func(prefix, remaining []int) {
		if len(remaining) == 0 {
			orders = append(orders, slices.Clone(prefix))
			return
		}
		for i, event := range remaining {
			next := append(slices.Clone(remaining[:i]), remaining[i+1:]...)
			permute(append(prefix, event), next)
		}
	}
	permute(nil, []int{0, 1, 2, 3, 4})
	for _, order := range orders {
		t.Run(fmt.Sprint(order), func(t *testing.T) {
			f := newHedgeFixture(t, 3, 3)
			now := time.Now().Truncate(time.Second)
			observations := make(map[int64]time.Time)
			canceled := make(map[int64]bool)
			reconcile := func() int64 {
				t.Helper()
				decision, err := ReconcileHedgeCohort(f.db, f.cohortID, now)
				if err != nil {
					t.Fatal(err)
				}
				selected := decision.Authorities[f.jobID]
				for _, cancellation := range decision.CancelAttempts {
					if canceled[cancellation.AttemptID] {
						continue
					}
					observed, known := observations[selected]
					if !known || now.Sub(observed) < 0 || now.Sub(observed) > 45*time.Second {
						t.Fatalf("new cancellation %d without fresh surviving execution: selected=%d observations=%v now=%v", cancellation.AttemptID, selected, observations, now)
					}
					if cancellation.AttemptID == selected {
						t.Fatalf("selected survivor %d was canceled", selected)
					}
					canceled[cancellation.AttemptID] = true
				}
				if selected != 0 && canceled[selected] {
					t.Fatalf("canceled attempt %d regained authority", selected)
				}
				if len(canceled) == len(f.attempts) {
					t.Fatal("all physical attempts canceled")
				}
				return selected
			}
			for _, event := range order {
				switch event {
				case 0, 1, 2:
					attempt := f.attempts[event]
					err := RecordHedgeExecutionStarted(f.db, attempt, now)
					if canceled[attempt] {
						if !errors.Is(err, ErrHedgeAuthorityLost) {
							t.Fatalf("late canceled command start = %v", err)
						}
					} else {
						if err != nil {
							t.Fatal(err)
						}
						observations[attempt] = now
					}
				case 3:
					reconcile()
				case 4:
					now = now.Add(time.Minute)
				}
			}
			selected := reconcile()
			// A fresh observation after the outage establishes one surviving
			// command and must settle the remaining duplicates, never all three.
			if selected == 0 {
				t.Fatal("no explicit surviving authority")
			}
			if err := RecordHedgeExecutionObservedLive(f.db, selected, now); err != nil {
				t.Fatal(err)
			}
			observations[selected] = now
			if got := reconcile(); got != selected {
				t.Fatalf("fresh survivor changed from %d to %d", selected, got)
			}
			if len(canceled) != 2 {
				t.Fatalf("fresh survivor did not settle duplicate commands: canceled=%v", canceled)
			}
		})
	}
}
