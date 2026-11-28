package db

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/placementintent"
)

func queuedHostIntent(t *testing.T) (*Job, *placementintent.Intent, func() *Job, func(*placementintent.Intent) error) {
	t.Helper()
	database := SetupTestDB(t)
	const command = "worker --task original"
	jobID, err := RecordQueuedWithGPU(database, "host-alpha", t.TempDir(), command, "original pool attachment", "")
	if err != nil {
		t.Fatal(err)
	}
	capCents := 17
	if err := SetJobCLIResourceOverrides(database, jobID, &CLIResourceOverrides{Host: "host-alpha", MaxSpendCents: &capCents}); err != nil {
		t.Fatal(err)
	}
	intent := &placementintent.Intent{
		SchemaVersion: placementintent.Schema, Mode: "pool", Consumer: "agent-offload",
		Candidates: []string{"host-alpha", "host-beta"}, CommandSHA256: placementintent.CommandDigest(command),
		SDKRequest: placementintent.Request{
			SchemaVersion:  placementintent.RequestSchema,
			Binding:        placementintent.Binding{JobID: ids.FormatJobID(jobID), IdempotencyKey: "original-task", ContextSHA256: strings.Repeat("a", 64)},
			Candidate:      placementintent.Candidate{Host: "host-alpha"},
			Worker:         json.RawMessage(`{"status_executable":"agent-offload-worker","run_executable":"agent-offload-task-worker","bin_dir":null,"bundle_id":null,"execution_source_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","protocol_version":2}`),
			Subject:        json.RawMessage(`{"harness":"omp","surface":"offload-task","selector":"original-selector","tool_policy":"workspace-write-no-shell","profile":null,"transport":"weft"}`),
			Requester:      json.RawMessage(`{"host":"original-requester","user":"operator"}`),
			Limits:         json.RawMessage(`{"max_cost_usd":0,"max_wall_seconds":3600}`),
			ConsumerPolicy: json.RawMessage(`{"role":"coding","original_server_policy_request":null,"original_server_policy_decision":null}`),
		},
		ConsumerContext: json.RawMessage(`{"schema_version":"agent-offload.placement-context/v1","original":"retained-context"}`),
	}
	readJob := func() *Job {
		t.Helper()
		job, err := GetJobByID(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	return readJob(), intent, readJob, func(intent *placementintent.Intent) error {
		return AttachHostPlacementIntent(t.Context(), database, jobID, intent)
	}
}

func TestOriginalPoolIntentPersistsWithoutChangingCommandBudgetOrAttempt(t *testing.T) {
	before, intent, readJob, attach := queuedHostIntent(t)
	if err := attach(intent); err != nil {
		t.Fatal(err)
	}
	after := readJob()
	if after.Command != before.Command || after.Host != before.Host || after.EffectiveStatus() != before.EffectiveStatus() ||
		after.LatestRunID == nil || before.LatestRunID == nil || *after.LatestRunID != *before.LatestRunID {
		t.Fatalf("original physical/logical contract changed: before=%+v after=%+v", before, after)
	}
	overrides := after.CLIResourceOverrides
	if overrides == nil || overrides.HostPlacementIntent == nil || overrides.Host != "" || overrides.MaxSpendCents == nil || *overrides.MaxSpendCents != 17 {
		t.Fatalf("pool authority erased unrelated overrides or retained a fabricated hardpin: %+v", overrides)
	}
	stored, err := json.Marshal(overrides.HostPlacementIntent)
	if err != nil {
		t.Fatal(err)
	}
	original, err := json.Marshal(intent)
	if err != nil {
		t.Fatal(err)
	}
	if string(stored) != string(original) {
		t.Fatal("ledger changed original SDK/consumer authority")
	}
	if err := attach(intent); err != nil {
		t.Fatal(err)
	}
	if err := attach(&placementintent.Intent{
		SchemaVersion: intent.SchemaVersion, Mode: intent.Mode, Consumer: intent.Consumer,
		Candidates: []string{"host-alpha", "outside-original-pool"}, CommandSHA256: intent.CommandSHA256,
		SDKRequest: intent.SDKRequest, ConsumerContext: intent.ConsumerContext,
	}); err == nil {
		t.Fatal("a later caller replaced immutable original pool authority")
	}
	retained, err := json.Marshal(readJob().CLIResourceOverrides.HostPlacementIntent)
	if err != nil {
		t.Fatal(err)
	}
	if string(retained) != string(stored) {
		t.Fatal("refused attachment changed retained authority")
	}
}

func TestPoolIntentAttachmentCannotClaimAnotherJobOrCommand(t *testing.T) {
	for _, field := range []string{"job", "command", "unbound-job"} {
		t.Run(field, func(t *testing.T) {
			before, intent, readJob, attach := queuedHostIntent(t)
			switch field {
			case "job":
				intent.SDKRequest.Binding.JobID = "wj999999"
			case "command":
				intent.CommandSHA256 = placementintent.CommandDigest("worker --task replacement")
			case "unbound-job":
				intent.SDKRequest.Binding.JobID = ""
			}
			if err := attach(intent); err == nil {
				t.Fatal("different original execution inherited this job's pool authority")
			}
			after := readJob()
			if after.CLIResourceOverrides == nil || after.CLIResourceOverrides.HostPlacementIntent != nil || after.CLIResourceOverrides.Host != before.CLIResourceOverrides.Host {
				t.Fatal("refused original binding changed job placement intent")
			}
		})
	}
}
