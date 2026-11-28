package controlplane

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

const (
	testArtifactSHA  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testSourceSHA    = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testJobSourceSHA = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
)

func validCheckpoint(t *testing.T) AllocationCheckpoint {
	t.Helper()
	artifactKey, err := AllocationCheckpointArtifactKey(731, "hold_01")
	if err != nil {
		t.Fatal(err)
	}
	return AllocationCheckpoint{
		Schema: AllocationCheckpointSchema, ID: "hold_01", InstanceID: 731,
		ProducerJobID: 4102, ProducerRunID: 9811,
		GPUUUIDs:       []string{"GPU-3a0f", "MIG-GPU-7bc1/1/0"},
		ArtifactSHA256: testArtifactSHA, ArtifactR2Key: artifactKey, SourceSHA256: testSourceSHA,
		CreatedAtUnix: 1_800_000_000, ExpiresAtUnix: 1_800_000_900, State: AllocationCheckpointHeld,
	}
}

func validDecision() AllocationCheckpointDecision {
	return AllocationCheckpointDecision{
		Schema: AllocationCheckpointDecisionSchema, RequestID: "request-22", CheckpointID: "hold_01",
		ArtifactSHA256: testArtifactSHA, GPUUUIDs: []string{"GPU-3a0f", "MIG-GPU-7bc1/1/0"}, Action: "continue",
		Jobs: &GraceJobsRequest{Jobs: []cloud.AgentJob{{ID: 4120, RunID: 9901, Command: "python train.py", SourceManifestSHA256: testJobSourceSHA}}},
	}
}

func TestAllocationCheckpointContinuationAndOrderIndependence(t *testing.T) {
	checkpoint, decision := validCheckpoint(t), validDecision()
	observed := []string{"MIG-GPU-7bc1/1/0", "GPU-3a0f"}
	checkpointBefore, decisionBefore, observedBefore := cloneCheckpoint(checkpoint), cloneDecision(decision), append([]string(nil), observed...)
	now := time.Unix(checkpoint.CreatedAtUnix+10, 0)
	if err := ValidateAllocationCheckpointAdmission(checkpoint, decision, observed, now); err != nil {
		t.Fatalf("valid continuation rejected: %v", err)
	}
	if !reflect.DeepEqual(checkpoint, checkpointBefore) || !reflect.DeepEqual(decision, decisionBefore) || !reflect.DeepEqual(observed, observedBefore) {
		t.Fatal("validation mutated checkpoint, decision, jobs, or observed UUIDs")
	}
}

func TestAllocationCheckpointRejectsUnknownOrChangedGPUEvidence(t *testing.T) {
	checkpoint, decision := validCheckpoint(t), validDecision()
	now := time.Unix(checkpoint.CreatedAtUnix+10, 0)
	cases := []struct {
		name     string
		observed []string
	}{
		{"unknown", nil}, {"empty", []string{}}, {"changed", []string{"GPU-3a0f", "GPU-other"}},
		{"missing", []string{"GPU-3a0f"}}, {"duplicate", []string{"GPU-3a0f", "GPU-3a0f"}},
		{"untrimmed", []string{"GPU-3a0f", " MIG-GPU-7bc1/1/0"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateAllocationCheckpointAdmission(checkpoint, decision, tc.observed, now); err == nil {
				t.Fatal("invalid GPU evidence admitted")
			}
		})
	}
	decision.GPUUUIDs[1] = "MIG-GPU-other/1/0"
	if err := ValidateAllocationCheckpointAdmission(checkpoint, decision, checkpoint.GPUUUIDs, now); err == nil {
		t.Fatal("decision with changed UUID set admitted")
	}
}

func TestAllocationCheckpointBindsArtifactAndIdentity(t *testing.T) {
	checkpoint, decision := validCheckpoint(t), validDecision()
	now := time.Unix(checkpoint.CreatedAtUnix+10, 0)
	mutations := []struct {
		name   string
		mutate func(*AllocationCheckpoint, *AllocationCheckpointDecision)
	}{
		{"artifact", func(_ *AllocationCheckpoint, d *AllocationCheckpointDecision) { d.ArtifactSHA256 = testSourceSHA }},
		{"checkpoint", func(_ *AllocationCheckpoint, d *AllocationCheckpointDecision) { d.CheckpointID = "another" }},
		{"instance artifact path", func(c *AllocationCheckpoint, _ *AllocationCheckpointDecision) { c.InstanceID++ }},
		{"substituted artifact path", func(c *AllocationCheckpoint, _ *AllocationCheckpointDecision) {
			c.ArtifactR2Key = "allocation-checkpoints/732/hold_01/artifact"
		}},
		{"source digest", func(c *AllocationCheckpoint, _ *AllocationCheckpointDecision) {
			c.SourceSHA256 = strings.ToUpper(testSourceSHA)
		}},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			c, d := cloneCheckpoint(checkpoint), cloneDecision(decision)
			tc.mutate(&c, &d)
			if err := ValidateAllocationCheckpointAdmission(c, d, checkpoint.GPUUUIDs, now); err == nil {
				t.Fatal("mismatched identity admitted")
			}
		})
	}
	decision.Jobs.Jobs[0].ID = checkpoint.ProducerJobID
	if err := ValidateAllocationCheckpointAdmission(checkpoint, decision, checkpoint.GPUUUIDs, now); err == nil {
		t.Fatal("producer job reused as consumer")
	}
}

func TestAllocationCheckpointTimeAndStateAreAdmissionBoundaries(t *testing.T) {
	checkpoint, decision := validCheckpoint(t), validDecision()
	for _, now := range []time.Time{time.Unix(checkpoint.CreatedAtUnix-1, 0), time.Unix(checkpoint.ExpiresAtUnix, 0)} {
		if err := ValidateAllocationCheckpointAdmission(checkpoint, decision, checkpoint.GPUUUIDs, now); err == nil {
			t.Fatalf("non-live hold admitted at %s", now)
		}
	}
	for _, state := range []string{AllocationCheckpointContinued, AllocationCheckpointDenied, AllocationCheckpointExpired, AllocationCheckpointReleased, "unknown"} {
		c := checkpoint
		c.State = state
		if err := ValidateAllocationCheckpointAdmission(c, decision, checkpoint.GPUUUIDs, time.Unix(checkpoint.CreatedAtUnix+1, 0)); err == nil {
			t.Errorf("state %q admitted as held", state)
		}
	}
}

func TestAllocationCheckpointStrictDecoding(t *testing.T) {
	checkpoint, decision := validCheckpoint(t), validDecision()
	cpJSON, _ := json.Marshal(checkpoint)
	decisionJSON, _ := json.Marshal(decision)
	if _, err := DecodeAllocationCheckpoint(cpJSON); err != nil {
		t.Fatalf("decode valid checkpoint: %v", err)
	}
	if _, err := DecodeAllocationCheckpointDecision(decisionJSON); err != nil {
		t.Fatalf("decode valid decision: %v", err)
	}
	for name, input := range map[string]string{
		"unknown schema": strings.Replace(string(cpJSON), AllocationCheckpointSchema, "weft.allocation-checkpoint/v9", 1),
		"unknown field":  strings.TrimSuffix(string(cpJSON), "}") + `,"extra":true}`,
		"trailing value": string(cpJSON) + ` {}`,
	} {
		t.Run("checkpoint "+name, func(t *testing.T) {
			if _, err := DecodeAllocationCheckpoint([]byte(input)); err == nil {
				t.Fatal("invalid JSON accepted")
			}
		})
	}
	for name, input := range map[string]string{
		"unknown schema": strings.Replace(string(decisionJSON), AllocationCheckpointDecisionSchema, "weft.allocation-checkpoint-decision/v9", 1),
		"unknown field":  strings.TrimSuffix(string(decisionJSON), "}") + `,"extra":true}`,
		"trailing value": string(decisionJSON) + ` false`,
	} {
		t.Run("decision "+name, func(t *testing.T) {
			if _, err := DecodeAllocationCheckpointDecision([]byte(input)); err == nil {
				t.Fatal("invalid JSON accepted")
			}
		})
	}
}

func TestAllocationCheckpointRejectsIllegalStateCombinations(t *testing.T) {
	base := validCheckpoint(t)
	cases := []struct {
		name string
		edit func(*AllocationCheckpoint)
	}{
		{"held consumer", func(c *AllocationCheckpoint) { c.ConsumerJobID = 5 }},
		{"held winner", func(c *AllocationCheckpoint) { c.DecisionRequestID = "request-1" }},
		{"continued missing run", func(c *AllocationCheckpoint) {
			c.State = AllocationCheckpointContinued
			c.ConsumerJobID = 6
			c.DecisionRequestID = "request-1"
		}},
		{"continued missing request", func(c *AllocationCheckpoint) {
			c.State = AllocationCheckpointContinued
			c.ConsumerJobID = 6
			c.ConsumerRunID = 7
		}},
		{"denied without request", func(c *AllocationCheckpoint) { c.State = AllocationCheckpointDenied }},
		{"denied with consumer", func(c *AllocationCheckpoint) {
			c.State = AllocationCheckpointDenied
			c.DecisionRequestID = "request-1"
			c.ConsumerJobID = 6
		}},
		{"expired consumer", func(c *AllocationCheckpoint) { c.State = AllocationCheckpointExpired; c.ConsumerJobID = 6 }},
		{"bad digest", func(c *AllocationCheckpoint) { c.ArtifactSHA256 = strings.ToUpper(testArtifactSHA) }},
		{"duplicate GPU", func(c *AllocationCheckpoint) { c.GPUUUIDs = []string{"GPU-same", "GPU-same"} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := base
			tc.edit(&c)
			if err := validateAllocationCheckpoint(c); err == nil {
				t.Fatal("invalid record accepted")
			}
		})
	}
}

func TestAllocationCheckpointDenyNeedsNoGPUObservationAndNoJobs(t *testing.T) {
	checkpoint := validCheckpoint(t)
	decision := validDecision()
	decision.Action = "deny"
	decision.Jobs = nil
	if err := ValidateAllocationCheckpointAdmission(checkpoint, decision, nil, time.Unix(checkpoint.CreatedAtUnix+1, 0)); err != nil {
		t.Fatalf("valid denial required GPU observation: %v", err)
	}
	decision.Jobs = &GraceJobsRequest{}
	if err := ValidateAllocationCheckpointAdmission(checkpoint, decision, nil, time.Unix(checkpoint.CreatedAtUnix+1, 0)); err == nil {
		t.Fatal("denial carrying jobs accepted")
	}
}

func TestAllocationCheckpointKeysValidateComponents(t *testing.T) {
	want := map[string]string{
		"status":   "allocation-checkpoints/731/hold_01/status.json",
		"artifact": "allocation-checkpoints/731/hold_01/artifact",
		"requests": "allocation-checkpoints/731/hold_01/requests/",
		"decision": "allocation-checkpoints/731/hold_01/requests/request-22.json",
		"ack":      "allocation-checkpoints/731/hold_01/acks/request-22.json",
	}
	status, e1 := AllocationCheckpointKey(731, "hold_01")
	artifact, e2 := AllocationCheckpointArtifactKey(731, "hold_01")
	requests, e3 := AllocationCheckpointRequestsPrefix(731, "hold_01")
	decision, e4 := AllocationCheckpointDecisionKey(731, "hold_01", "request-22")
	ack, e5 := AllocationCheckpointAckKey(731, "hold_01", "request-22")
	got := map[string]string{"status": status, "artifact": artifact, "requests": requests, "decision": decision, "ack": ack}
	for _, err := range []error{e1, e2, e3, e4, e5} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("keys mismatch: got %#v want %#v", got, want)
	}
	for _, invalidID := range []string{"", "../hold", "hold/child", "white space", "hold.1", "é"} {
		if _, err := AllocationCheckpointKey(731, invalidID); err == nil {
			t.Errorf("unsafe checkpoint ID %q accepted", invalidID)
		}
		if _, err := AllocationCheckpointDecisionKey(731, "hold_01", invalidID); err == nil {
			t.Errorf("unsafe request ID %q accepted", invalidID)
		}
	}
	if _, err := AllocationCheckpointAckKey(0, "hold_01", "request-22"); err == nil {
		t.Fatal("nonpositive instance accepted")
	}
}

func cloneCheckpoint(c AllocationCheckpoint) AllocationCheckpoint {
	c.GPUUUIDs = append([]string(nil), c.GPUUUIDs...)
	return c
}
func cloneDecision(d AllocationCheckpointDecision) AllocationCheckpointDecision {
	d.GPUUUIDs = append([]string(nil), d.GPUUUIDs...)
	if d.Jobs != nil {
		jobs := *d.Jobs
		jobs.Jobs = append([]cloud.AgentJob(nil), d.Jobs.Jobs...)
		d.Jobs = &jobs
	}
	return d
}
