package runner

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestDeclaredWorkerResultRequiresASTInvocationAndContainedPath(t *testing.T) {
	workDir, logDir := t.TempDir(), t.TempDir()
	paths := NewJobPaths(logDir, 91)
	if err := WriteMetaFile(paths, 91, 0, workDir, "printf 'agent-execution-worker execute'", "", 100, "", nil); err != nil {
		t.Fatal(err)
	}
	if got := db.CaptureWorkerSemanticOutcome(paths.Meta, workDir, 100, 200); got != nil {
		t.Fatalf("ordinary shell output declared a worker: %+v", got)
	}
	command := "agent-execution-worker execute --evidence-out ../escape.json -- codex exec"
	if err := WriteMetaFile(paths, 91, 0, workDir, command, "", 100, "", nil); err != nil {
		t.Fatal(err)
	}
	got := db.CaptureWorkerSemanticOutcome(paths.Meta, workDir, 100, 200)
	if got == nil || !got.Invalid || !got.Failed() {
		t.Fatalf("escaping result path was not rejected: %+v", got)
	}
}

func TestDeclaredWorkerResultRejectsSymlinkEscape(t *testing.T) {
	workDir, outside, logDir := t.TempDir(), t.TempDir(), t.TempDir()
	workDirAlias := filepath.Join(t.TempDir(), "workdir")
	if err := os.Symlink(workDir, workDirAlias); err != nil {
		t.Fatal(err)
	}
	workDir = workDirAlias
	if err := os.WriteFile(filepath.Join(outside, "result.json"), []byte(`{}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "result.json"), filepath.Join(workDir, "result.json")); err != nil {
		t.Fatal(err)
	}
	paths := NewJobPaths(logDir, 92)
	command := "agent-execution-worker execute --evidence-out result.json -- codex exec"
	if err := WriteMetaFile(paths, 92, 0, workDir, command, "", 100, "", nil); err != nil {
		t.Fatal(err)
	}
	got := db.CaptureWorkerSemanticOutcome(paths.Meta, workDir, 100, 200)
	if got == nil || !got.Invalid || !got.Failed() {
		t.Fatalf("symlink escape was not rejected: %+v", got)
	}
}

func TestDeclaredWorkerResultCapturesAliasedWorkdirAndRejectsStaleEvidence(t *testing.T) {
	workDir, logDir := t.TempDir(), t.TempDir()
	workDirAlias := filepath.Join(t.TempDir(), "workdir")
	if err := os.Symlink(workDir, workDirAlias); err != nil {
		t.Fatal(err)
	}
	workDir = workDirAlias
	paths := NewJobPaths(logDir, 93)
	command := "agent-execution-worker execute --evidence-out evidence.json -- codex exec"
	if err := WriteMetaFile(paths, 93, 0, workDir, command, "", 100, "", nil); err != nil {
		t.Fatal(err)
	}
	result := `{"schema_version":"agent-execution.worker-result/v1","status":"harness_failed","worker_protocol_version":1,"model_call_id":"call-1","provider":"codex","worker_version":"test","worker_cwd":"/runtime","ctx_version":"ctx","session_id":"session","model_call_started":true,"failure":"harness failed","harness":{"exit_status":1,"stdout":"","stderr":"failed"},"started_at":110,"completed_at":190}`
	if err := os.WriteFile(filepath.Join(workDir, "evidence.json"), []byte(result), 0o644); err != nil {
		t.Fatal(err)
	}
	got := db.CaptureWorkerSemanticOutcome(paths.Meta, workDir, 100, 200)
	if got == nil || got.Invalid || got.Status != db.WorkerResultStatusHarnessFailed || !got.Failed() {
		t.Fatalf("captured worker result = %+v; want valid harness failure", got)
	}
	stale := `{"schema_version":"agent-execution.worker-result/v1","status":"harness_failed","worker_protocol_version":1,"model_call_id":"call-1","provider":"codex","worker_version":"test","worker_cwd":"/runtime","ctx_version":"ctx","session_id":"session","model_call_started":true,"failure":"harness failed","harness":{"exit_status":1,"stdout":"","stderr":"failed"},"started_at":10,"completed_at":90}`
	if err := os.WriteFile(filepath.Join(workDir, "evidence.json"), []byte(stale), 0o644); err != nil {
		t.Fatal(err)
	}
	got = db.CaptureWorkerSemanticOutcome(paths.Meta, workDir, 100, 200)
	if got == nil || !got.Invalid || !got.Failed() {
		t.Fatalf("stale attempt evidence was not rejected: %+v", got)
	}
}

func TestWorkerSemanticDependencyGateRequiresCurrentCapture(t *testing.T) {
	logDir := t.TempDir()
	meta := "completion_token=current"
	if err := os.WriteFile(filepath.Join(logDir, "91.meta"), []byte(meta), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(logDir, "91.status"), []byte("0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := CheckDependencies("91:any", nil, logDir); got.Result != DepWaiting {
		t.Fatalf("status-only dependency result = %+v; want capture pending", got)
	}
	record := CompletionRecord{
		RunID:           12,
		CompletionToken: "current",
		ExitCode:        0,
		WorkerResult: &db.CompletionSemanticOutcome{
			SchemaVersion: db.AgentExecutionWorkerResultSchema,
			Status:        db.WorkerResultStatusHarnessFailed,
			Failure:       "harness failed",
		},
	}
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	paths := NewJobPaths(logDir, 91)
	if err := os.WriteFile(paths.Completion, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if got := CheckDependencies("91", nil, logDir); got.Result != DepFailed {
		t.Fatalf("success dependency result = %+v; want failed", got)
	}
	if got := CheckDependencies("91:any", nil, logDir); got.Result != DepOK {
		t.Fatalf(":any dependency result = %+v; want ready", got)
	}
	record.CompletionToken = "stale"
	data, err = json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.Completion, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if got := CheckDependencies("91:any", nil, logDir); got.Result != DepWaiting {
		t.Fatalf("stale capture dependency result = %+v; want waiting", got)
	}
}

func TestProtocolTwoWorkerResultMustMatchDeclaredModelCallPath(t *testing.T) {
	workDir, logDir := t.TempDir(), t.TempDir()
	resultPath := filepath.Join(workDir, ".agent-execution", "results", "call-1.json")
	if err := os.MkdirAll(filepath.Dir(resultPath), 0o755); err != nil {
		t.Fatal(err)
	}
	result := `{"schema_version":"agent-execution.worker-result/v1","status":"harness_failed","worker_protocol_version":2,"model_call_id":"stale-call","provider":"codex","worker_version":"test","worker_cwd":"/runtime","ctx_version":"ctx","session_id":"session","model_call_started":true,"failure":"harness failed","harness":{"exit_status":1,"stdout":"","stderr":"failed"},"started_at":110,"completed_at":190}`
	if err := os.WriteFile(resultPath, []byte(result), 0o644); err != nil {
		t.Fatal(err)
	}
	paths := NewJobPaths(logDir, 94)
	command := "agent-execution-worker execute --expect-protocol 2 --model-call-id call-1 -- codex exec"
	if err := WriteMetaFile(paths, 94, 0, workDir, command, "", 100, "", nil); err != nil {
		t.Fatal(err)
	}
	got := db.CaptureWorkerSemanticOutcome(paths.Meta, workDir, 100, 200)
	if got == nil || !got.Invalid || !got.Failed() {
		t.Fatalf("mismatched model-call evidence was not rejected: %+v", got)
	}
}

func TestDeclaredWorkerResultRejectsMissingAndMalformedEvidence(t *testing.T) {
	workDir, logDir := t.TempDir(), t.TempDir()
	paths := NewJobPaths(logDir, 95)
	command := "agent-review-worker execute --evidence-out outputs/review.json -- codex exec"
	if err := WriteMetaFile(paths, 95, 0, workDir, command, "", 100, "", nil); err != nil {
		t.Fatal(err)
	}
	got := db.CaptureWorkerSemanticOutcome(paths.Meta, workDir, 100, 200)
	if got == nil || !got.Invalid || !got.Failed() {
		t.Fatalf("missing declared evidence was not rejected: %+v", got)
	}
	resultPath := filepath.Join(workDir, "outputs", "review.json")
	if err := os.MkdirAll(filepath.Dir(resultPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(resultPath, []byte(`{broken`), 0o644); err != nil {
		t.Fatal(err)
	}
	got = db.CaptureWorkerSemanticOutcome(paths.Meta, workDir, 100, 200)
	if got == nil || !got.Invalid || !got.Failed() {
		t.Fatalf("malformed declared evidence was not rejected: %+v", got)
	}
}
