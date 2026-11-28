package daemonapi

import (
	"context"
	"fmt"
	"os"
	"time"
)

const HealthVersion = 1
const HealthSourceKind = "local_daemon_cache"

// HealthSnapshot describes observations, not a verdict about job or provider health.
// A nil source or loop is unknown, accompanied by its reason. Ages describe the
// cached loop observation; generating a response does not refresh that observation.
type HealthSnapshot struct {
	Version           int           `json:"version"`
	CapturedAt        time.Time     `json:"captured_at"`
	Generation        uint64        `json:"generation"`
	Source            *HealthSource `json:"source"`
	UnknownReason     string        `json:"unknown_reason,omitempty"`
	Loop              *HealthLoop   `json:"loop"`
	LoopUnknownReason string        `json:"loop_unknown_reason,omitempty"`
}

// ReportedStartedAt is the daemon owner's reported identity timestamp, not a
// native kernel PID-start reference. Null metadata remains unknown.
type HealthSource struct {
	Kind              string  `json:"kind"`
	PID               int     `json:"pid"`
	Version           *string `json:"version"`
	Executable        *string `json:"executable"`
	ReportedStartedAt *int64  `json:"reported_started_at"`
}

type HealthLoop struct {
	State                  string           `json:"state"`
	ObservedAt             time.Time        `json:"observed_at"`
	AgeNS                  *int64           `json:"age_ns"`
	AgeUnknownReason       string           `json:"age_unknown_reason,omitempty"`
	CurrentIteration       *HealthIteration `json:"current_iteration"`
	LastCompletedIteration *HealthIteration `json:"last_completed_iteration"`
}

// Completion means the iteration reached its wait boundary, not that every
// operation succeeded. Current iterations include wake-state observation.
type HealthIteration struct {
	Number                int        `json:"number"`
	StartedAt             time.Time  `json:"started_at"`
	CompletedAt           *time.Time `json:"completed_at"`
	DurationNS            *int64     `json:"duration_ns"`
	DurationUnknownReason string     `json:"duration_unknown_reason,omitempty"`
}

func (s HealthSnapshot) Validate() error {
	if s.Version != HealthVersion || s.CapturedAt.IsZero() {
		return fmt.Errorf("invalid daemon health version or capture time")
	}
	if s.Source == nil {
		if s.UnknownReason == "" || s.Loop != nil || s.Generation != 0 {
			return fmt.Errorf("unknown daemon health source has contradictory observations")
		}
	} else {
		if s.UnknownReason != "" || s.Source.Kind != HealthSourceKind || s.Source.PID <= 0 {
			return fmt.Errorf("invalid daemon health source provenance")
		}
		if (s.Source.Version != nil && *s.Source.Version == "") ||
			(s.Source.Executable != nil && *s.Source.Executable == "") ||
			(s.Source.ReportedStartedAt != nil && *s.Source.ReportedStartedAt <= 0) {
			return fmt.Errorf("unavailable daemon identity metadata must be null")
		}
	}
	if s.Loop == nil {
		if s.LoopUnknownReason == "" || s.Generation != 0 {
			return fmt.Errorf("unknown daemon loop requires a reason and no generation")
		}
		return nil
	}
	if s.LoopUnknownReason != "" || s.Generation == 0 || s.Loop.ObservedAt.IsZero() {
		return fmt.Errorf("invalid daemon loop observation provenance")
	}
	if err := validateHealthDuration(s.Loop.AgeNS, s.Loop.AgeUnknownReason); err != nil {
		return fmt.Errorf("daemon loop age: %w", err)
	}
	switch s.Loop.State {
	case "working":
		if s.Loop.CurrentIteration == nil {
			return fmt.Errorf("working daemon loop has no current iteration")
		}
	case "waiting":
		if s.Loop.CurrentIteration != nil || s.Loop.LastCompletedIteration == nil {
			return fmt.Errorf("waiting daemon loop has contradictory iteration evidence")
		}
	default:
		return fmt.Errorf("invalid daemon loop state %q", s.Loop.State)
	}
	if current := s.Loop.CurrentIteration; current != nil {
		if err := current.validate(false); err != nil {
			return err
		}
	}
	if last := s.Loop.LastCompletedIteration; last != nil {
		if err := last.validate(true); err != nil {
			return err
		}
		if current := s.Loop.CurrentIteration; current != nil && current.Number <= last.Number {
			return fmt.Errorf("current daemon iteration does not follow the completed iteration")
		}
	}
	return nil
}

func validateHealthDuration(value *int64, unknownReason string) error {
	if value == nil {
		if unknownReason == "" {
			return fmt.Errorf("unknown duration requires a reason")
		}
	} else if *value < 0 || unknownReason != "" {
		return fmt.Errorf("known duration must be nonnegative with no unknown reason")
	}
	return nil
}

func (p HealthIteration) validate(completed bool) error {
	if p.Number <= 0 || p.StartedAt.IsZero() || completed != (p.CompletedAt != nil) {
		return fmt.Errorf("invalid daemon iteration identity or completion evidence")
	}
	if p.CompletedAt != nil && p.CompletedAt.IsZero() {
		return fmt.Errorf("completed daemon iteration has no completion time")
	}
	return validateHealthDuration(p.DurationNS, p.DurationUnknownReason)
}

func DialHealth(ctx context.Context, socketPath string) (HealthSnapshot, error) {
	event, err := roundTrip(ctx, socketPath, Request{Type: RequestHealth, ClientPID: os.Getpid()})
	if err != nil {
		return HealthSnapshot{}, err
	}
	if event.Type == EventError {
		return HealthSnapshot{}, fmt.Errorf("daemon health: %s", event.Error)
	}
	if event.Type != EventHealth || event.APIVersion != HealthVersion || event.Health == nil {
		return HealthSnapshot{}, fmt.Errorf("daemon health: unexpected response %q", event.Type)
	}
	if err := event.Health.Validate(); err != nil {
		return HealthSnapshot{}, fmt.Errorf("daemon health: %w", err)
	}
	return *event.Health, nil
}
