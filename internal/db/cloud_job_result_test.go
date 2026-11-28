package db

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseCloudJobResultPreservesSemanticFailureAndFactualExit(t *testing.T) {
	dir := t.TempDir()
	completion := `{"run_id":17,"exit_code":0,"start_time":1700000001,"end_time":1700000011,"worker_result":{"schema_version":"agent-execution.worker-result/v1","status":"harness_failed","failure":"harness failed"}}`
	if err := os.WriteFile(filepath.Join(dir, "42.completion.json"), []byte(completion), 0o644); err != nil {
		t.Fatal(err)
	}
	result := ParseCloudJobResult(dir, "42")
	if result.ExitCode == nil || *result.ExitCode != 0 || result.RunID != 17 || result.Semantic == nil || !result.Semantic.Failed() {
		t.Fatalf("parsed cloud result = %+v; want semantic failure with factual exit zero", result)
	}
}

func TestParseCloudJobResultDoesNotInferZeroFromMissingCompletionExit(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "42.completion.json"), []byte(`{"run_id":17}`), 0o644); err != nil {
		t.Fatal(err)
	}
	result := ParseCloudJobResult(dir, "42")
	if result.ExitCode != nil {
		t.Fatalf("missing exit_code parsed as %d; want unknown", *result.ExitCode)
	}
}
