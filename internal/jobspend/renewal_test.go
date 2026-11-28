package jobspend

import (
	"testing"
	"time"
)

func TestRenewalExtendsOneAttemptTowardFullLogicalCap(t *testing.T) {
	capMicros := int64(1_000_000)
	first := Grant{Scope: Scope, JobID: 1, AttemptID: 2, CapMicros: &capMicros, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: 250_000}
	start := time.Unix(1_800_000_000, 0)
	initialEnd, err := first.Deadline(start)
	if err != nil {
		t.Fatal(err)
	}
	next := first
	next.Generation++
	next.ReservationMicros = capMicros
	if err := first.ValidateRenewal(next); err != nil {
		t.Fatal(err)
	}
	fullEnd, err := next.Deadline(start)
	if err != nil || initialEnd.Sub(start) != 250*time.Second || fullEnd.Sub(start) != 1000*time.Second {
		t.Fatalf("renewal shrank the logical cap: initial=%v renewed=%v err=%v", initialEnd, fullEnd, err)
	}
	if err := next.ValidateRenewal(next); err != nil {
		t.Fatalf("exact repeated delivery refused: %v", err)
	}
	for name, mutate := range map[string]func(*Grant){
		"same generation changes money": func(g *Grant) { g.Generation = first.Generation },
		"foreign attempt":               func(g *Grant) { g.AttemptID++ },
		"rate changed":                  func(g *Grant) { g.HourlyRateMicros++ },
		"cap exceeded":                  func(g *Grant) { g.ReservationMicros++ },
		"past spend reset":              func(g *Grant) { g.PriorMicros = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := next
			mutate(&invalid)
			if err := first.ValidateRenewal(invalid); err == nil {
				t.Fatal("invalid funding authority extended the attempt")
			}
		})
	}
}

func TestLiveRenewalCannotBecomeFinalZeroReceipt(t *testing.T) {
	capMicros := int64(1_000_000)
	grant := Grant{Scope: Scope, JobID: 1, AttemptID: 2, CapMicros: &capMicros, HourlyRateMicros: 3_600_000, Generation: 1, ReservationMicros: 250_000}
	start := time.Unix(1_800_000_000, 0)
	request := RenewalRequest{Grant: grant, StartedUnixNano: start.UnixNano(), ObservedUnixNano: start.Add(100 * time.Second).UnixNano(), Micros: 100_000}
	if err := request.Validate(); err != nil {
		t.Fatal(err)
	}
	request.Micros--
	if err := request.Validate(); err == nil {
		t.Fatal("underreported live cost was accepted")
	}
	unknown := Receipt{Grant: grant}
	if err := unknown.Validate(); err == nil {
		t.Fatal("missing meter became a zero-cost completion")
	}
	neverStarted := Receipt{Grant: grant, Outcome: ReceiptNeverStarted}
	if err := neverStarted.Validate(); err != nil {
		t.Fatal(err)
	}
	neverStarted.StartedUnixNano = start.UnixNano()
	if err := neverStarted.Validate(); err == nil {
		t.Fatal("started meter was refunded as never started")
	}
	metered := Receipt{Grant: grant, Outcome: ReceiptMetered, StartedUnixNano: start.UnixNano(), EndedUnixNano: start.Add(time.Second).UnixNano(), Micros: 1000}
	if err := metered.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestLeaseIncrementLeavesConcurrentFundingWithoutFractionalStop(t *testing.T) {
	remaining := int64(1_000_000)
	for range 8 {
		increment, err := LeaseIncrement(remaining, 3_600_000)
		if err != nil || increment <= 0 || increment >= remaining {
			t.Fatalf("one attempt monopolized initial funding: available=%d increment=%d err=%v", remaining, increment, err)
		}
		remaining -= increment
	}
	if _, err := LeaseIncrement(0, 3_600_000); err == nil {
		t.Fatal("empty shared budget minted a grant")
	}
}
