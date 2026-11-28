package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/runner"
)

func runtimeSidecarFixture(t *testing.T, metaRunID int64) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	queueDir := filepath.Join(home, ".cache", "weft", "queue")
	logDir := filepath.Join(home, ".cache", "weft", "logs")
	if err := os.MkdirAll(queueDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(logDir, "42.pid"), 0755); err != nil {
		t.Fatal(err)
	}
	current := int64(42)
	state := runner.NewState()
	state.Current = &current
	state.Running["42"] = runner.RunningJobState{RunID: 1042, GPUDevices: []string{"2"}}
	if err := state.Save(filepath.Join(queueDir, "default.state.json")); err != nil {
		t.Fatal(err)
	}
	if err := runner.WriteMetaFile(runner.JobPaths{Meta: filepath.Join(logDir, "42.meta")}, 42, metaRunID,
		"/private/attempt", "true", "", 1700000100, "", nil); err != nil {
		t.Fatal(err)
	}
	return logDir
}

func decodeBatchRuntimeField(t *testing.T, line string) (db.AttemptRuntimeObservation, []string) {
	t.Helper()
	fields := strings.Split(strings.TrimSpace(line), "|")
	marker := -1
	for i, field := range fields {
		if field == batchRuntimeProtocolV1 {
			if marker != -1 {
				t.Fatalf("duplicate runtime marker in %q", line)
			}
			marker = i
		}
	}
	if marker == -1 || marker+1 >= len(fields) {
		t.Fatalf("no runtime block in %q", line)
	}
	payload, err := base64.StdEncoding.DecodeString(fields[marker+1])
	if err != nil {
		t.Fatalf("runtime payload: %v", err)
	}
	var observed db.AttemptRuntimeObservation
	if err := json.Unmarshal(payload, &observed); err != nil {
		t.Fatalf("decode runtime payload: %v", err)
	}
	return observed, fields
}

func TestBatchStatusActiveCarriesVersionedRuntimeEvidence(t *testing.T) {
	runtimeSidecarFixture(t, 1042)
	output := strings.TrimSpace(captureStdout(t, func() { batchStatus([]int64{42}) }))
	if !strings.HasPrefix(output, "JOB|42|CURRENT|2|") || !strings.HasSuffix(output, "|run-v1|1042") {
		t.Fatalf("active status lost its trailer fields: %q", output)
	}
	observed, fields := decodeBatchRuntimeField(t, output)
	if observed.SchemaVersion != db.AttemptRuntimeSchemaVersion || observed.StartTime != 1700000100 || observed.EndTime != 0 {
		t.Fatalf("active runtime observation = %+v", observed)
	}
	hostname, _ := os.Hostname()
	if observed.Host != hostname {
		t.Fatalf("runtime host = %q, want the worker's own hostname %q", observed.Host, hostname)
	}
	// The runtime block sits before the run-v1 trailer, so the source and
	// run-v1 fields keep their historical positions.
	if fields[len(fields)-2] != "run-v1" || fields[3] != "2" {
		t.Fatalf("runtime block shifted existing protocol fields: %v", fields)
	}
}

func TestBatchStatusRuntimeRequiresSamePhysicalRun(t *testing.T) {
	for _, metaRunID := range []int64{1041, 1043} {
		t.Run(fmt.Sprint(metaRunID), func(t *testing.T) {
			runtimeSidecarFixture(t, metaRunID)
			output := strings.TrimSpace(captureStdout(t, func() { batchStatus([]int64{42}) }))
			if strings.Contains(output, batchRuntimeProtocolV1) {
				t.Fatalf("sidecar for run %d attested runtime for current run 1042: %q", metaRunID, output)
			}
			if !strings.HasSuffix(output, "|run-v1|1042") {
				t.Fatalf("active physical ownership lost: %q", output)
			}
		})
	}
}

func TestBatchStatusMalformedOrLegacySidecarEmitsNoRuntime(t *testing.T) {
	for _, test := range []struct {
		name string
		meta string
	}{
		{"duplicate host", "job_id=42\nrun_id=1042\nstart_time=1700000100\nhost=worker-a\nhost=worker-b\n"},
		{"duplicate start", "job_id=42\nrun_id=1042\nstart_time=1\nstart_time=2\nhost=worker-a\n"},
		{"invalid start", "job_id=42\nrun_id=1042\nstart_time=not-a-clock\nhost=worker-a\n"},
		{"legacy without evidence", "completion_token=current\njob_id=42\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			logDir := runtimeSidecarFixture(t, 1042)
			if err := os.WriteFile(filepath.Join(logDir, "42.meta"), []byte(test.meta), 0o644); err != nil {
				t.Fatal(err)
			}
			output := strings.TrimSpace(captureStdout(t, func() { batchStatus([]int64{42}) }))
			if strings.Contains(output, batchRuntimeProtocolV1) {
				t.Fatalf("malformed or legacy sidecar emitted runtime evidence: %q", output)
			}
			if !strings.HasSuffix(output, "|run-v1|1042") {
				t.Fatalf("active physical ownership lost: %q", output)
			}
		})
	}
}

func TestBatchStatusCompletedCarriesProducerEndClock(t *testing.T) {
	logDir := runtimeSidecarFixture(t, 7)
	metaPath := filepath.Join(logDir, "42.meta")
	token, err := readJobCompletionToken(metaPath)
	if err != nil || token == "" {
		t.Fatalf("read completion token: %q %v", token, err)
	}
	if err := os.WriteFile(filepath.Join(logDir, "42.status"), []byte("0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	record, err := json.Marshal(runner.CompletionRecord{
		RunID:           7,
		CompletionToken: token,
		ExitCode:        0,
		StartTime:       1700000150,
		EndTime:         1700000300,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(logDir, "42.completion.json"), record, 0o644); err != nil {
		t.Fatal(err)
	}
	output := captureStdout(t, func() {
		// The status mtime is the controller's observation clock, not the
		// producer end; the runtime block must carry the latter.
		if !reportCompletedStatusFile(logDir, 42, 7) {
			t.Fatal("matching capture did not report completion")
		}
	})
	fields := strings.Split(strings.TrimSpace(output), "|")
	if len(fields) < 18 || fields[3] != "0" || fields[17] != "completion-v1" {
		t.Fatalf("completed line = %q", output)
	}
	if fields[15] != batchRuntimeProtocolV1 {
		t.Fatalf("completed line lost the versioned runtime block: %q", output)
	}
	observed, _ := decodeBatchRuntimeField(t, output)
	hostname, _ := os.Hostname()
	if observed.SchemaVersion != db.AttemptRuntimeSchemaVersion ||
		observed.Host != hostname ||
		observed.StartTime != 1700000100 ||
		observed.EndTime != 1700000300 {
		t.Fatalf("completed runtime observation = %+v", observed)
	}
}
