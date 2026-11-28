package db

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestCLITimingEmitsVersionedMonotonicRecordAndResets(t *testing.T) {
	ResetCLITiming()
	timing := StartCLITiming()
	if span := timing.spans["migration_gate"]; span.Status != "not_executed" || span.DurationNS != 0 {
		t.Fatalf("initial migration state = %+v", span)
	}
	start := time.Now()
	timing.Add("database_open", time.Since(start), true)
	timing.Mark("migration_apply", "not_executed")
	var output bytes.Buffer
	timing.Emit(&output, "weft status")
	var record struct {
		Kind    string                   `json:"kind"`
		Version int                      `json:"version"`
		Unit    string                   `json:"duration_unit"`
		Total   int64                    `json:"total_duration_ns"`
		Command string                   `json:"command"`
		Spans   map[string]CLITimingSpan `json:"spans"`
	}
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatalf("decode timing record: %v", err)
	}
	if record.Kind != "weft.cli-timing" || record.Version != 1 || record.Unit != "ns" || record.Total <= 0 {
		t.Fatalf("unexpected timing envelope: %+v", record)
	}
	if record.Command != "weft status" {
		t.Fatalf("command = %q", record.Command)
	}
	if span := record.Spans["database_open"]; span.Status != "measured" || span.DurationNS < 0 || !span.Inclusive {
		t.Fatalf("database span = %+v", span)
	}
	if span := record.Spans["migration_apply"]; span.Status != "not_executed" || span.DurationNS != 0 {
		t.Fatalf("unexecuted span = %+v", span)
	}
	if strings.Contains(output.String(), "argv") || CurrentCLITiming() != nil {
		t.Fatalf("record leaked raw arguments or recorder remained active: %s", output.String())
	}
}

func TestCLITimingPreservesRepeatedMeasurementsAndRecorderOwnership(t *testing.T) {
	ResetCLITiming()
	old := StartCLITiming()
	old.Add("phase", 2*time.Nanosecond, false)
	old.Add("phase", 3*time.Nanosecond, false)
	old.Mark("phase", "not_executed")
	span := old.spans["phase"]
	if span.Status != "measured" || span.DurationNS != 5 || span.Count != 2 {
		t.Fatalf("repeated measurement = %+v", span)
	}
	newer := StartCLITiming()
	var output bytes.Buffer
	old.Emit(&output, "weft status")
	if CurrentCLITiming() != newer {
		t.Fatal("emitting an old recorder cleared a newer invocation")
	}
	ResetCLITiming()
}

func TestCLITimingConcurrentPhasesAreSafe(t *testing.T) {
	ResetCLITiming()
	timing := StartCLITiming()
	const workers = 16
	done := make(chan struct{}, workers)
	for i := 0; i < workers; i++ {
		go func(i int) { timing.Add("phase", time.Duration(i+1), false); done <- struct{}{} }(i)
	}
	for i := 0; i < workers; i++ {
		<-done
	}
	if timing.spans["phase"].Status != "measured" {
		t.Fatal("concurrent phase was not recorded")
	}
	ResetCLITiming()
}
