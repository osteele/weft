package jobspend

import (
	"fmt"
	"time"
)

// LeaseTargetWindow bounds new funding requests in money at the immutable rate.
// Integer monetary precision can make the corresponding interval longer.
const LeaseTargetWindow = 2 * time.Minute

// RenewalRequest reports live metered progress, not physical completion. Its
// grant identifies the exact authorization being extended; a request never
// refunds an outstanding reservation.
type RenewalRequest struct {
	Grant            Grant `json:"grant"`
	StartedUnixNano  int64 `json:"started_unix_nano"`
	ObservedUnixNano int64 `json:"observed_unix_nano"`
	Micros           int64 `json:"micros"`
}

func (r RenewalRequest) Validate() error {
	if err := r.Grant.Validate(); err != nil {
		return err
	}
	if r.Grant.CapMicros == nil || r.StartedUnixNano <= 0 || r.ObservedUnixNano < r.StartedUnixNano {
		return fmt.Errorf("invalid job rental renewal anchors or scope")
	}
	amount, err := Charge(r.Grant.HourlyRateMicros, time.Duration(r.ObservedUnixNano-r.StartedUnixNano))
	if err != nil {
		return err
	}
	if amount != r.Micros {
		return fmt.Errorf("job rental renewal charge mismatch")
	}
	return nil
}

// ValidateRenewal accepts an exact replay or an increased, generation-bound
// cumulative allowance. Polling may skip generations, but cannot change the
// attempt, rate or full logical-job cap, reduce funding, or reset history.
func (g Grant) ValidateRenewal(next Grant) error {
	if err := g.Validate(); err != nil {
		return err
	}
	if err := next.Validate(); err != nil {
		return err
	}
	if g.CapMicros == nil || next.CapMicros == nil ||
		g.JobID != next.JobID || g.AttemptID != next.AttemptID ||
		g.HourlyRateMicros != next.HourlyRateMicros || *g.CapMicros != *next.CapMicros {
		return fmt.Errorf("job rental renewal authority mismatch")
	}
	if next.Generation == g.Generation && next.PriorMicros == g.PriorMicros && next.ReservationMicros == g.ReservationMicros {
		return nil
	}
	if next.Generation <= g.Generation || next.PriorMicros < g.PriorMicros || next.ReservationMicros <= g.ReservationMicros {
		return fmt.Errorf("job rental renewal regresses or changes a generation")
	}
	return nil
}

// LeaseIncrement leaves funding available to concurrent attempts instead of
// reserving the whole remaining job cap. Each successful renewal can extend
// the same attempt toward the full cap; this is not a fractional attempt cap.
func LeaseIncrement(availableMicros, rateMicros int64) (int64, error) {
	if availableMicros <= 0 {
		return 0, fmt.Errorf("job rental funding unavailable")
	}
	window, err := Charge(rateMicros, LeaseTargetWindow)
	if err != nil {
		return 0, err
	}
	share := (availableMicros-1)/4 + 1
	return min(window, share), nil
}

func RenewalKey(jobID, attemptID int64) string {
	return fmt.Sprintf("jobs/%d/runs/%d/rental-spend-renewal.json", jobID, attemptID)
}

func GrantKey(jobID, attemptID int64) string {
	return fmt.Sprintf("jobs/%d/runs/%d/rental-spend-grant.json", jobID, attemptID)
}
