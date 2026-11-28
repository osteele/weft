package placementintent

import (
	"encoding/json"
	"strings"
	"testing"
)

func originalIntent(t *testing.T) *Intent {
	t.Helper()
	intent := &Intent{
		SchemaVersion: Schema, Mode: "pool", Candidates: []string{"host-alpha", "host-beta"},
		Consumer: "agent-offload", CommandSHA256: CommandDigest("worker --task original"),
		SDKRequest: Request{
			SchemaVersion:  RequestSchema,
			Binding:        Binding{IdempotencyKey: "original-task", ContextSHA256: strings.Repeat("a", 64)},
			Candidate:      Candidate{Host: "host-alpha"},
			Worker:         json.RawMessage(`{"status_executable":"agent-offload-worker","run_executable":"agent-offload-task-worker","bin_dir":null,"bundle_id":null,"execution_source_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","protocol_version":2}`),
			Subject:        json.RawMessage(`{"harness":"omp","surface":"offload-task","selector":"retained-selector","tool_policy":"workspace-write-no-shell","profile":null,"transport":"weft"}`),
			Requester:      json.RawMessage(`{"host":"original-requester","user":"operator"}`),
			Limits:         json.RawMessage(`{"max_cost_usd":0,"max_wall_seconds":3600}`),
			ConsumerPolicy: json.RawMessage(`{"role":"coding","original_server_policy_request":null,"original_server_policy_decision":null}`),
		},
		ConsumerContext: json.RawMessage(`{"schema_version":"agent-offload.placement-context/v1","original":"producer-context"}`),
	}
	if err := intent.ValidateAdmission("worker --task original", "", "host-alpha"); err != nil {
		t.Fatal(err)
	}
	return intent
}

func TestQualificationCannotExpandPoolOrRebindOriginalJob(t *testing.T) {
	intent := originalIntent(t)
	before, err := json.Marshal(intent)
	if err != nil {
		t.Fatal(err)
	}
	request, err := intent.RequestFor("wj123", "host-beta")
	if err != nil {
		t.Fatal(err)
	}
	if request.Candidate.Host != "host-beta" || request.Binding.JobID != "wj123" {
		t.Fatalf("qualification did not select bound destination: %+v", request)
	}
	if request.Binding.IdempotencyKey != intent.SDKRequest.Binding.IdempotencyKey ||
		request.Binding.ContextSHA256 != intent.SDKRequest.Binding.ContextSHA256 ||
		string(request.Worker) != string(intent.SDKRequest.Worker) ||
		string(request.Limits) != string(intent.SDKRequest.Limits) ||
		string(request.ConsumerPolicy) != string(intent.SDKRequest.ConsumerPolicy) {
		t.Fatal("destination qualification changed retained SDK authority")
	}
	after, err := json.Marshal(intent)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("qualification mutated original intent")
	}
	if _, err := intent.RequestFor("wj123", "outside-pool"); err == nil {
		t.Fatal("qualification expanded original pool")
	}
	intent.SDKRequest.Binding.JobID = "wj123"
	if _, err := intent.RequestFor("wj124", "host-beta"); err == nil {
		t.Fatal("qualification rebound original logical job")
	}
}

func TestIntentAttachmentRequiresExactCommandAndExistingJobBinding(t *testing.T) {
	intent := originalIntent(t)
	if err := intent.ValidateAdmission("worker --task replacement", "", "host-alpha"); err == nil {
		t.Fatal("changed command inherited original placement authority")
	}
	if err := intent.ValidateAdmission("worker --task original", "wj123", "host-alpha"); err == nil {
		t.Fatal("existing-job attachment accepted absent original job binding")
	}
	intent.SDKRequest.Binding.JobID = "wj123"
	if err := intent.ValidateAdmission("worker --task original", "wj123", "host-alpha"); err != nil {
		t.Fatal(err)
	}
	if err := intent.ValidateAdmission("worker --task original", "", "host-alpha"); err == nil {
		t.Fatal("new admission reused an existing job binding")
	}
	if err := intent.ValidateAdmission("worker --task original", "wj123", "outside-pool"); err == nil {
		t.Fatal("attachment accepted destination outside original pool")
	}
}

func TestMalformedIntentNeverBecomesImplicitPoolAuthority(t *testing.T) {
	for _, mutate := range []struct {
		name   string
		change func(*Intent)
	}{
		{"mode", func(i *Intent) { i.Mode = "pinned" }},
		{"duplicate-host", func(i *Intent) { i.Candidates = []string{"host-alpha", "host-alpha"} }},
		{"unknown-consumer", func(i *Intent) { i.Consumer = "another-owner" }},
		{"missing-context", func(i *Intent) { i.ConsumerContext = nil }},
		{"missing-request", func(i *Intent) { i.SDKRequest.SchemaVersion = "" }},
	} {
		t.Run(mutate.name, func(t *testing.T) {
			intent := originalIntent(t)
			mutate.change(intent)
			data, err := json.Marshal(intent)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := Decode(strings.NewReader(string(data))); err == nil {
				t.Fatal("malformed intent was admitted")
			}
		})
	}
}
