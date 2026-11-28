package ops

import (
	"context"
	"testing"
	"time"
)

func TestSettlingStageBudgetLeavesTimeForLaterStages(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name      string
		remaining time.Duration // negative means no deadline
		want      time.Duration
	}{
		{"no deadline uses the cap", -1, settlingStageMaxBudget},
		{"ample time uses the cap", 5 * time.Minute, settlingStageMaxBudget},
		{"tight pass gets a third of what remains", 6 * time.Second, 2 * time.Second},
		{"expired pass gets nothing", -time.Second, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.name != "no deadline uses the cap" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, now.Add(tc.remaining))
				defer cancel()
			}
			if got := settlingStageBudget(ctx, now); got != tc.want {
				t.Fatalf("budget = %s, want %s", got, tc.want)
			}
		})
	}
}
