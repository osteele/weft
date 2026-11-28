package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestGPUCountAdmissionRejectionTerminatesAsInfrastructure(t *testing.T) {
	binDir := t.TempDir()
	nvidiaSMI := filepath.Join(binDir, "nvidia-smi")
	if err := os.WriteFile(nvidiaSMI, []byte("#!/bin/sh\nprintf '0\\n'\n"), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	result := runJobSequence([]cloud.AgentJob{{ID: 902, RunID: 9020, GPUCount: 2}}, jobSequenceConfig{
		InstanceID: 9020, LogDir: t.TempDir(), SelfDestructCmd: "true",
	})
	if !result.AnyFailed || !result.AnyInfraFailed || result.StartedJobCount != 0 {
		t.Fatalf("admission result = %+v, want failed infrastructure rejection before job start", result)
	}
	status, reason := terminalOutcomeForSequence(result)
	if status != db.LaunchStatusFailed || reason != db.TerminationReasonInfraFailure {
		t.Fatalf("terminal outcome = (%q, %q), want failed / infra_failure", status, reason)
	}
}
