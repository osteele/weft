package db

import (
	"context"
	"encoding/json"
	"testing"
)

func TestIsExecutionAffectingTag(t *testing.T) {
	for _, tc := range []struct {
		tag  string
		want bool
	}{
		{tag: TagBenchmark, want: true},
		{tag: "host-telemetry", want: true},
		{tag: "no-host-telemetry", want: true},
		{tag: "processed", want: false},
		{tag: "exp-7", want: false},
	} {
		if got := IsExecutionAffectingTag(tc.tag); got != tc.want {
			t.Errorf("IsExecutionAffectingTag(%q) = %v, want %v", tc.tag, got, tc.want)
		}
	}
}

func TestSetJobTagContextQueuesTelemetryUpdateForExactAttempt(t *testing.T) {
	for _, tag := range []string{"host-telemetry", "no-host-telemetry"} {
		t.Run(tag, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, err := RecordQueued(database, "host-alpha", "/tmp", "echo test", "telemetry tag")
			if err != nil {
				t.Fatal(err)
			}
			job, err := GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.LatestRunID == nil {
				t.Fatal("queued job has no run ID")
			}
			if err := SetJobTagContext(context.Background(), database, jobID, tag, true); err != nil {
				t.Fatal(err)
			}
			pending, err := GetDeferredOperations(database, job.Host)
			if err != nil {
				t.Fatal(err)
			}
			if len(pending) != 1 || pending[0].Operation != OpUpdateQueuedJob || pending[0].JobID != jobID {
				t.Fatalf("queued tag intent = %+v, want one exact-attempt queue update", pending)
			}
			var binding struct {
				RunID int64 `json:"run_id"`
			}
			if err := json.Unmarshal([]byte(pending[0].Payload), &binding); err != nil {
				t.Fatal(err)
			}
			if binding.RunID != *job.LatestRunID {
				t.Fatalf("tag intent run ID = %d, want %d", binding.RunID, *job.LatestRunID)
			}
		})
	}
}
