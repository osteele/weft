package sysload

import (
	"testing"
	"time"
)

func TestScaleBudgetForStretchesWithLoadUpToCap(t *testing.T) {
	const idle = 10 * time.Second
	for _, tc := range []struct {
		perCPU float64
		want   time.Duration
	}{
		{perCPU: 0, want: idle},   // unknown load (or zero CPUs): idle budget
		{perCPU: 0.5, want: idle}, // not oversubscribed
		{perCPU: 1, want: idle},   // exactly saturated
		{perCPU: 2.5, want: 25 * time.Second},
		{perCPU: 10.5, want: 60 * time.Second}, // capped at MaxBudgetFactor
	} {
		if got := ScaleBudgetFor(idle, tc.perCPU); got != tc.want {
			t.Errorf("ScaleBudgetFor(%s, %v) = %s, want %s", idle, tc.perCPU, got, tc.want)
		}
	}
}
