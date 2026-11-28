// Package jobspend defines the exact-attempt rental accounting protocol.
package jobspend

import (
	"fmt"
	"math"
	"math/bits"
	"time"
)

const Scope = "logical_job_setup_run/v2"

// Grant reserves a cumulative, renewable allowance for one physical attempt.
// CapMicros is the full logical-job cap; ReservationMicros is this attempt's
// funded ceiling, not a replacement cap. Nil CapMicros is an uncapped meter.
type Grant struct {
	Scope             string `json:"scope"`
	JobID             int64  `json:"job_id"`
	AttemptID         int64  `json:"attempt_id"`
	CapMicros         *int64 `json:"cap_micros,omitempty"`
	PriorMicros       int64  `json:"prior_micros"`
	HourlyRateMicros  int64  `json:"hourly_rate_micros"`
	Generation        int64  `json:"generation"`
	ReservationMicros int64  `json:"reservation_micros"`
}

type ReceiptOutcome string

const (
	ReceiptMetered      ReceiptOutcome = "metered"
	ReceiptNeverStarted ReceiptOutcome = "never_started"
)

// Receipt records setup plus execution, never queue wait or another job's time.
// Nanosecond anchors avoid rounding away short attempts. A receipt is final;
// missing evidence is not a zero charge.
type Receipt struct {
	Grant           Grant          `json:"grant"`
	StartedUnixNano int64          `json:"started_unix_nano"`
	EndedUnixNano   int64          `json:"ended_unix_nano"`
	Micros          int64          `json:"micros"`
	Outcome         ReceiptOutcome `json:"outcome"`
}

func Charge(rate int64, elapsed time.Duration) (int64, error) {
	if rate <= 0 || elapsed < 0 {
		return 0, fmt.Errorf("job rental meter unknown")
	}
	hi, lo := bits.Mul64(uint64(rate), uint64(elapsed))
	if hi >= uint64(time.Hour) {
		return 0, fmt.Errorf("job rental meter overflow")
	}
	amount, rem := bits.Div64(hi, lo, uint64(time.Hour))
	if amount > math.MaxInt64 || (amount == math.MaxInt64 && rem != 0) {
		return 0, fmt.Errorf("job rental meter overflow")
	}
	if rem != 0 {
		amount++
	}
	return int64(amount), nil
}

func (g Grant) Validate() error {
	if g.Scope != Scope || g.JobID <= 0 || g.AttemptID <= 0 || g.HourlyRateMicros <= 0 || g.PriorMicros < 0 {
		return fmt.Errorf("invalid job rental grant")
	}
	if g.CapMicros == nil {
		if g.Generation != 0 || g.ReservationMicros != 0 {
			return fmt.Errorf("uncapped meter cannot reserve job funding")
		}
		return nil
	}
	if *g.CapMicros <= 0 || g.PriorMicros >= *g.CapMicros {
		return fmt.Errorf("job spend cap exhausted")
	}
	if g.Generation <= 0 || g.ReservationMicros <= 0 || g.ReservationMicros > *g.CapMicros-g.PriorMicros {
		return fmt.Errorf("invalid job rental reservation")
	}
	return nil
}

func (g Grant) Deadline(start time.Time) (time.Time, error) {
	if err := g.Validate(); err != nil {
		return time.Time{}, err
	}
	if g.CapMicros == nil {
		return time.Time{}, nil
	}
	duration, err := AllowanceDuration(g.ReservationMicros, g.HourlyRateMicros)
	if err != nil {
		return time.Time{}, err
	}
	return start.Add(duration), nil
}

// AllowanceDuration floors the interval: fractional nanoseconds cannot extend
// a financial authorization. Unknown rates and overflow refuse admission.
func AllowanceDuration(remaining, rate int64) (time.Duration, error) {
	if remaining <= 0 || rate <= 0 {
		return 0, fmt.Errorf("spend allowance exhausted or meter unknown")
	}
	hi, lo := bits.Mul64(uint64(remaining), uint64(time.Hour))
	if hi >= uint64(rate) {
		return 0, fmt.Errorf("spend duration overflow")
	}
	ns, _ := bits.Div64(hi, lo, uint64(rate))
	if ns > math.MaxInt64 {
		return 0, fmt.Errorf("spend duration overflow")
	}
	return time.Duration(ns), nil
}

func (r Receipt) Validate() error {
	if err := r.Grant.Validate(); err != nil {
		return err
	}
	switch r.Outcome {
	case ReceiptNeverStarted:
		if r.StartedUnixNano != 0 || r.EndedUnixNano != 0 || r.Micros != 0 {
			return fmt.Errorf("never-started receipt contains metered work")
		}
		return nil
	case ReceiptMetered:
	default:
		return fmt.Errorf("job rental receipt outcome absent or invalid")
	}
	if r.StartedUnixNano <= 0 || r.EndedUnixNano < r.StartedUnixNano {
		return fmt.Errorf("invalid job rental meter anchors")
	}
	charge, err := Charge(r.Grant.HourlyRateMicros, time.Duration(r.EndedUnixNano-r.StartedUnixNano))
	if err != nil {
		return err
	}
	if charge != r.Micros {
		return fmt.Errorf("job rental receipt charge mismatch")
	}
	return nil
}
