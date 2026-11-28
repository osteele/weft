package campaign

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
)

const frozenScriptPinSHA = "607a30d783dfa663caf39e06633721c8d4cfcd7e"

// writeFrozenScriptProject writes a pinned-source project whose PEP 723 block
// declares the canonical openai-community/gpt2 rename while the pinned script
// body loads the legacy 'gpt2' repo id at a pinned revision — the shape the
// physical failure exhibited: a superseded script declaration must not
// resurrect itself into the executable payload after an accepted edit.
func writeFrozenScriptProject(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	script := "# /// script\n#\n# [tool.weft]\n# inputs = [\"hf:openai-community/gpt2\"]\n# ///\n" +
		"from transformers import GPT2Config\n" +
		"config = GPT2Config.from_pretrained('gpt2', revision='" + frozenScriptPinSHA + "')\n"
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write fixture script: %v", err)
	}
	return dir
}

// recordClaimedFrozenScriptJob records a queued job against that project with
// the submit-time source pin, opens its claimed attempt on a live launch, and
// records the post-edit selection and replacement intent. It returns the
// freshly loaded row the dispatch path would hold.
func recordClaimedFrozenScriptJob(t *testing.T, dir, editCase string, inputs []string, replaced bool) *db.Job {
	t.Helper()
	database := setupTestDB(t)
	jobID, err := db.RecordQueued(database, "", dir, "python train.py", editCase)
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	pin := &db.JobSourceMetadata{
		Pin: &db.JobSourcePinMetadata{
			Hash: frozenScriptPinSHA,
			Roots: []db.JobSourcePinRootMetadata{{
				LocalPath:     dir,
				MountBasename: filepath.Base(dir),
			}},
		},
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: pin}); err != nil {
		t.Fatalf("record source pin: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai"})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusQueued); err != nil {
		t.Fatalf("create claimed attempt: %v", err)
	}
	if err := db.SetJobInputs(database, jobID, inputs); err != nil {
		t.Fatalf("record inputs: %v", err)
	}
	meta := &db.JobMetadata{Source: pin, InputsReplacedByCLI: replaced}
	if err := db.SetJobMetadata(database, jobID, meta); err != nil {
		t.Fatalf("record replacement intent: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load job: %v", err)
	}
	return job
}

// captureClaimedPayload runs the effective-input refresh that the accepted
// edit and requeue paths run before dispatch (ops.ComputeProjectDerivedMetadata
// / ApplyProjectDerivedMetadata, the one resolver that honors
// InputsReplacedByCLI), then captures the campaign payload from the refreshed
// row exactly as newCloudAgentJob does at claim time.
func captureClaimedPayload(t *testing.T, job *db.Job) cloud.AgentJob {
	t.Helper()
	derived, err := ops.ComputeProjectDerivedMetadata(job)
	if err != nil {
		t.Fatalf("effective-input refresh: %v", err)
	}
	ops.ApplyProjectDerivedMetadata(job, derived)
	agentJob, err := newCloudAgentJob(job, "/attempt/tree/project")
	if err != nil {
		t.Fatalf("build agent job payload: %v", err)
	}
	return agentJob
}

// TestClaimedAgentJobPayloadHonorsEditedInputSelection drives the real
// payload-capture boundary for a queued edit: an edit that replaced the
// script's declaration with hf:gpt2 must reach the claimed attempt's payload
// verbatim, with no resurrected script declaration and no best-effort echo of
// it, and the frozen source pin must survive unchanged.
func TestClaimedAgentJobPayloadHonorsEditedInputSelection(t *testing.T) {
	dir := writeFrozenScriptProject(t)
	job := recordClaimedFrozenScriptJob(t, dir, "edited explicit selection", []string{"hf:gpt2"}, true)

	agentJob := captureClaimedPayload(t, job)

	if len(agentJob.Inputs) != 1 || agentJob.Inputs[0] != "hf:gpt2" {
		t.Fatalf("payload inputs = %v, want exactly the edited explicit selection hf:gpt2", agentJob.Inputs)
	}
	if len(agentJob.BestEffortInputs) != 0 {
		t.Fatalf("payload best-effort inputs = %v, want none after the explicit edit", agentJob.BestEffortInputs)
	}
	if agentJob.SourceManifestSHA256 != frozenScriptPinSHA {
		t.Fatalf("payload source pin = %q, want the frozen source identity preserved", agentJob.SourceManifestSHA256)
	}
}

// TestClaimedAgentJobPayloadHonorsExplicitClear extends the same boundary to
// an accepted --clear-inputs: the captured payload stages nothing for inputs,
// and the superseded script declaration stays suppressed.
func TestClaimedAgentJobPayloadHonorsExplicitClear(t *testing.T) {
	dir := writeFrozenScriptProject(t)
	job := recordClaimedFrozenScriptJob(t, dir, "explicit clear", nil, true)

	agentJob := captureClaimedPayload(t, job)

	if len(agentJob.Inputs) != 0 {
		t.Fatalf("payload inputs = %v, want empty after --clear-inputs", agentJob.Inputs)
	}
	if len(agentJob.BestEffortInputs) != 0 {
		t.Fatalf("payload best-effort inputs = %v, want empty after --clear-inputs", agentJob.BestEffortInputs)
	}
}
