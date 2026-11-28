package r2keys

import (
	"testing"

	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataplane"
)

func TestControlAndDataPlaneJobRunPrefixesStayInLockstep(t *testing.T) {
	jobID := int64(441)
	runID := int64(123)
	if got, want := controlplane.JobPrefix(jobID), dataplane.JobPrefix(jobID); got != want {
		t.Fatalf("JobPrefix mismatch: controlplane=%q dataplane=%q", got, want)
	}
	if got, want := controlplane.JobRunPrefix(jobID, runID), dataplane.JobRunPrefix(jobID, runID); got != want {
		t.Fatalf("JobRunPrefix mismatch: controlplane=%q dataplane=%q", got, want)
	}
	if got, want := controlplane.JobRunPrefix(jobID, 0), dataplane.JobRunPrefix(jobID, 0); got != want {
		t.Fatalf("legacy JobRunPrefix mismatch: controlplane=%q dataplane=%q", got, want)
	}
}

func TestExtractRunID(t *testing.T) {
	tests := []struct {
		key  string
		want int64
	}{
		{"jobs/441/runs/123/.complete", 123},
		{"jobs/441/.complete", 0},
		{"jobs/441/runs/abc/.complete", 0},
		{"", 0},
	}
	for _, tt := range tests {
		got := ExtractRunID(tt.key)
		if got != tt.want {
			t.Errorf("ExtractRunID(%q) = %d, want %d", tt.key, got, tt.want)
		}
	}
}

func TestHedgeAttemptKeysAreAttemptScoped(t *testing.T) {
	if got, want := HedgeExecutionStarted(71, 902), "hedge/attempts/902/jobs/71/execution-started.json"; got != want {
		t.Fatalf("HedgeExecutionStarted = %q, want %q", got, want)
	}
	if got, want := HedgeExecutionGrant(902), "hedge/attempts/902/execution-grant.json"; got != want {
		t.Fatalf("HedgeExecutionGrant = %q, want %q", got, want)
	}
	if got, want := HedgePublicationGrant(902), "hedge/attempts/902/publication-grant.json"; got != want {
		t.Fatalf("HedgePublicationGrant = %q, want %q", got, want)
	}
}

func TestInstanceObservabilityKeys(t *testing.T) {
	if got := InstanceAgentDied(42); got != "instance/42/agent-died.json" {
		t.Fatalf("InstanceAgentDied = %q", got)
	}
}
func TestHostTelemetryKeysAreAttemptScoped(t *testing.T) {
	if got, want := JobAttemptLiveHostTelemetry(441, 123), "jobs/441/runs/123/host-telemetry.jsonl"; got != want {
		t.Fatalf("live host telemetry key = %q, want %q", got, want)
	}
	if got, want := JobAttemptRawHostTelemetry(441, 123), "jobs/441/runs/123/raw-host-telemetry.jsonl"; got != want {
		t.Fatalf("raw host telemetry key = %q, want %q", got, want)
	}
}
