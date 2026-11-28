package jobspend

import (
	"math"
	"testing"
	"time"
)

func TestJobSpendExactAllowanceAndUnknown(t *testing.T) {
	cap := int64(1_000_000)
	g := Grant{Scope: Scope, JobID: 10, AttemptID: 20, CapMicros: &cap, PriorMicros: 600_000, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: 400_000}
	start := time.Unix(1800000000, 0)
	deadline, err := g.Deadline(start)
	if err != nil || deadline.Sub(start) != 400*time.Second {
		t.Fatalf("deadline=%v err=%v", deadline, err)
	}
	charge, err := Charge(g.HourlyRateMicros, deadline.Sub(start))
	if err != nil || charge != 400_000 {
		t.Fatalf("charge=%d err=%v", charge, err)
	}
	if got, err := Charge(1, time.Nanosecond); err != nil || got != 1 {
		t.Fatalf("round up=%d %v", got, err)
	}
	if _, err := Charge(0, time.Hour); err == nil {
		t.Fatal("unknown rate became free")
	}
	if _, err := Charge(math.MaxInt64, time.Duration(math.MaxInt64)); err == nil {
		t.Fatal("overflow accepted")
	}
	g.PriorMicros = cap
	if _, err := g.Deadline(start); err == nil {
		t.Fatal("exhausted job acquired fresh allowance")
	}
}

func TestJobSpendScopesDoNotShareElapsed(t *testing.T) {
	cap := int64(1_000_000)
	first := Grant{Scope: Scope, JobID: 1, AttemptID: 1, CapMicros: &cap, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: cap}
	next := Grant{Scope: Scope, JobID: 2, AttemptID: 2, CapMicros: &cap, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: cap}
	start := time.Unix(1800000000, 0)
	firstEnd, _ := first.Deadline(start)
	secondStart := firstEnd.Add(time.Hour)
	secondEnd, err := next.Deadline(secondStart)
	if err != nil || secondEnd.Sub(secondStart) != 1000*time.Second {
		t.Fatalf("next job consumed previous spend: %v %v", secondEnd, err)
	}
}
