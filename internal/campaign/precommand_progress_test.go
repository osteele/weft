package campaign

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func TestPreCommandStallProgressEvidence(t *testing.T) {
	for _, tc := range []struct {
		name        string
		progressAgo time.Duration
		present     bool
		want        InstanceActionKind
	}{
		{"wj9762 still downloading", 5 * time.Minute, true, ActionNone},
		{"progress stopped", 50 * time.Minute, true, ActionSetupStalled},
		// A zero progress_at is no evidence: the sidecar's clock starts at its
		// own start, so zero comes only from an agent that never measured.
		{"zero progress is no evidence", 0, true, ActionDisplayOnly},
		{"legacy heartbeat", 0, false, ActionDisplayOnly},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := preCommandParams(2*time.Hour, 30*time.Second, "setup:9624")
			p.RawInstancePhase = "setup:9624"
			if tc.present {
				value := int64(0)
				if tc.progressAgo > 0 {
					value = p.Now.Add(-tc.progressAgo).Unix()
				}
				p.Heartbeat.ProgressAt = &value
			}
			got := newPreCommandReconciler().CheckInstance(p)
			if got.Kind != tc.want {
				t.Fatalf("action = %+v, want kind %v", got, tc.want)
			}
			if tc.want == ActionSetupStalled && (got.TerminalStatus != db.LaunchStatusFailed || got.TerminationReason != db.TerminationReasonPhaseStall || !got.DestroyProvider || !got.ResetJobs || got.AttemptOutcome != db.AttemptOutcomeOrphaned) {
				t.Fatalf("wrong termination action: %+v", got)
			}
		})
	}
}
