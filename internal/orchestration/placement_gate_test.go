package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/placementintent"
)

const (
	placementTestJobID   = "wj42"
	placementTestCommand = "agent-review run --bundle b1"
)

var placementTestNow = time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)

// testPlacementIntent returns a valid review pool intent over host-a and
// host-b whose SDK binding job_id is empty, as recorded at initial weft run.
func testPlacementIntent(t *testing.T) *placementintent.Intent {
	t.Helper()
	intent := &placementintent.Intent{
		SchemaVersion: "weft.host-placement-intent/v1",
		Mode:          "pool",
		Candidates:    []string{"host-a", "host-b"},
		Consumer:      "agent-review",
		CommandSHA256: placementintent.CommandDigest(placementTestCommand),
		SDKRequest: placementintent.Request{
			SchemaVersion: "agent-execution.placement-qualification-request/v1",
			Binding: placementintent.Binding{
				JobID:          "",
				IdempotencyKey: "idem-review-1",
				ContextSHA256:  strings.Repeat("c", 64),
			},
			Candidate:      placementintent.Candidate{Host: "host-a"},
			Worker:         json.RawMessage(`{"name":"review-worker","protocol":3}`),
			Subject:        json.RawMessage(`{"repo":"weft","generation":7}`),
			Requester:      json.RawMessage(`{"principal":"reviewer"}`),
			Limits:         json.RawMessage(`{"budget_usd":4}`),
			ConsumerPolicy: json.RawMessage(`{"server_policy":"strict"}`),
		},
		ConsumerContext: json.RawMessage(`{"schema_version":"agent-review.context/v1","bundle":"b1"}`),
	}
	if err := intent.Validate(); err != nil {
		t.Fatalf("test intent invalid: %v", err)
	}
	return intent
}

// gateHarness records the collaborator call sequence and what each collaborator
// was given. Its qualify function builds the proof the gate must accept.
type gateHarness struct {
	t          *testing.T
	intent     *placementintent.Intent
	host       string
	calls      []string
	policy     PlacementPolicy
	policyErr  error
	proof      func(host string) (*placementintent.Qualification, error)
	recheck    PlacementRecheckResult
	recheckErr error

	qualifyIntents  []*placementintent.Intent
	qualifyJobs     []string
	qualifyCommands []string
	recheckBindings []placementintent.Binding
}

func newGateHarness(t *testing.T, host string) *gateHarness {
	t.Helper()
	h := &gateHarness{
		t:       t,
		intent:  testPlacementIntent(t),
		host:    host,
		policy:  PlacementPolicy{Known: true, Constraints: PlacementAdmit},
		recheck: PlacementRecheckResult{Decision: PlacementAdmit},
	}
	h.proof = func(host string) (*placementintent.Qualification, error) {
		return h.validProof(host), nil
	}
	return h
}

// validProof is the proof placementintent.Qualify returns for an admitted host:
// bound to the original job's binding and the candidate, valid for ten minutes.
func (h *gateHarness) validProof(host string) *placementintent.Qualification {
	request, err := h.intent.RequestFor(placementTestJobID, host)
	if err != nil {
		h.t.Fatalf("request for %s: %v", host, err)
	}
	return &placementintent.Qualification{
		Binding:       request.Binding,
		Host:          host,
		RequestSHA256: strings.Repeat("a", 64),
		ValidUntil:    placementTestNow.Add(10 * time.Minute),
	}
}

func (h *gateHarness) input() PlacementGateInput {
	return PlacementGateInput{
		Intent:  h.intent,
		JobID:   placementTestJobID,
		Command: placementTestCommand,
		Host:    h.host,
		Now:     placementTestNow,
		Policy: func(_ context.Context, host string) (PlacementPolicy, error) {
			h.calls = append(h.calls, "policy:"+host)
			return h.policy, h.policyErr
		},
		Qualify: func(_ context.Context, intent *placementintent.Intent, jobID, command, host string) (*placementintent.Qualification, error) {
			h.calls = append(h.calls, "qualify:"+host)
			h.qualifyIntents = append(h.qualifyIntents, intent)
			h.qualifyJobs = append(h.qualifyJobs, jobID)
			h.qualifyCommands = append(h.qualifyCommands, command)
			return h.proof(host)
		},
		Recheck: func(_ context.Context, binding placementintent.Binding, host string) (PlacementRecheckResult, error) {
			h.calls = append(h.calls, "recheck:"+host)
			h.recheckBindings = append(h.recheckBindings, binding)
			return h.recheck, h.recheckErr
		},
	}
}

func (h *gateHarness) evaluate() PlacementGateResult {
	h.t.Helper()
	result, err := EvaluatePlacementGate(context.Background(), h.input())
	if err != nil {
		h.t.Fatalf("EvaluatePlacementGate: %v", err)
	}
	return result
}

func requireDecision(t *testing.T, result PlacementGateResult, want PlacementDecision) {
	t.Helper()
	if result.Decision != want {
		t.Fatalf("decision = %q (%v), want %q", result.Decision, result.Reasons, want)
	}
	if want != PlacementAdmit && len(result.Reasons) == 0 {
		t.Fatalf("%s result carries no reason", want)
	}
	if want == PlacementUnknown {
		for _, reason := range result.Reasons {
			if !strings.Contains(reason, "status unknown") {
				t.Fatalf("unknown reason %q does not say status unknown", reason)
			}
		}
	}
	if want != PlacementAdmit && (!result.ValidUntil.IsZero() || result.RequestSHA256 != "") {
		t.Fatalf("non-admit result carries an admission lease: %+v", result)
	}
}

func requireCalls(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("call sequence = %v, want %v", got, want)
	}
}

func TestPlacementGateNotApplicableWithoutIntent(t *testing.T) {
	h := newGateHarness(t, "host-a")
	in := h.input()
	in.Intent = nil
	result, err := EvaluatePlacementGate(context.Background(), in)
	if !errors.Is(err, ErrPlacementGateNotApplicable) {
		t.Fatalf("err = %v, want ErrPlacementGateNotApplicable", err)
	}
	if result.Decision == PlacementAdmit {
		t.Fatal("a job without a pool intent was admitted")
	}
	requireCalls(t, h.calls)
}

func TestPlacementGatePolicyStopsBeforeQualification(t *testing.T) {
	cases := []struct {
		name      string
		host      string
		policy    PlacementPolicy
		policyErr error
		want      PlacementDecision
		calls     []string
		contains  string
	}{
		{"cordoned", "host-a", PlacementPolicy{Known: true, Cordoned: true, CordonReason: "scheduled drain", Constraints: PlacementAdmit}, nil, PlacementRefuse, []string{"policy:host-a"}, "scheduled drain"},
		{"not in intent set", "host-z", PlacementPolicy{Known: true, Constraints: PlacementAdmit}, nil, PlacementRefuse, nil, "not in the original placement intent candidates"},
		{"policy unknown", "host-a", PlacementPolicy{Known: false}, nil, PlacementUnknown, []string{"policy:host-a"}, "no fresh or cached authoritative host policy"},
		{"policy error", "host-a", PlacementPolicy{}, errors.New("db busy"), PlacementUnknown, []string{"policy:host-a"}, "db busy"},
		{"original constraints refused", "host-a", PlacementPolicy{Known: true, Constraints: PlacementRefuse, ConstraintReasons: []string{"needs 24GB"}}, nil, PlacementRefuse, []string{"policy:host-a"}, "needs 24GB"},
		{"original constraints unknown", "host-a", PlacementPolicy{Known: true, Constraints: PlacementUnknown, ConstraintReasons: []string{"memory not observed"}}, nil, PlacementUnknown, []string{"policy:host-a"}, "memory not observed"},
		{"zero-value constraints are not admit", "host-a", PlacementPolicy{Known: true}, nil, PlacementUnknown, []string{"policy:host-a"}, "original placement constraint"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newGateHarness(t, tc.host)
			h.policy, h.policyErr = tc.policy, tc.policyErr
			result := h.evaluate()
			requireDecision(t, result, tc.want)
			requireCalls(t, h.calls, tc.calls...)
			if !strings.Contains(strings.Join(result.Reasons, "\n"), tc.contains) {
				t.Fatalf("reasons %v do not mention %q", result.Reasons, tc.contains)
			}
		})
	}
}

func TestPlacementGateQualificationOutcomes(t *testing.T) {
	cases := []struct {
		name     string
		proof    func(h *gateHarness, host string) (*placementintent.Qualification, error)
		contains string
	}{
		{"producer unavailable or refused", func(*gateHarness, string) (*placementintent.Qualification, error) {
			return nil, errors.New("agent-review placement qualification unavailable: exit status 1")
		}, "placement qualification unavailable"},
		{"no proof returned", func(*gateHarness, string) (*placementintent.Qualification, error) { return nil, nil }, "no admission proof returned"},
		{"expired proof", func(h *gateHarness, host string) (*placementintent.Qualification, error) {
			proof := h.validProof(host)
			proof.ValidUntil = placementTestNow
			return proof, nil
		}, "absent or expired"},
		{"proof bound to another idempotency key", func(h *gateHarness, host string) (*placementintent.Qualification, error) {
			proof := h.validProof(host)
			proof.Binding.IdempotencyKey = "idem-other"
			return proof, nil
		}, "does not bind this original job and destination"},
		{"proof bound to another job", func(h *gateHarness, host string) (*placementintent.Qualification, error) {
			proof := h.validProof(host)
			proof.Binding.JobID = "wj99"
			return proof, nil
		}, "does not bind this original job and destination"},
		{"proof for another host", func(h *gateHarness, host string) (*placementintent.Qualification, error) {
			proof := h.validProof(host)
			proof.Host = "host-b"
			return proof, nil
		}, "does not bind this original job and destination"},
		{"proof without a request digest", func(h *gateHarness, host string) (*placementintent.Qualification, error) {
			proof := h.validProof(host)
			proof.RequestSHA256 = ""
			return proof, nil
		}, "does not bind this original job and destination"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newGateHarness(t, "host-a")
			h.proof = func(host string) (*placementintent.Qualification, error) { return tc.proof(h, host) }
			result := h.evaluate()
			requireDecision(t, result, PlacementUnknown)
			requireCalls(t, h.calls, "policy:host-a", "qualify:host-a")
			if !strings.Contains(strings.Join(result.Reasons, "\n"), tc.contains) {
				t.Fatalf("reasons %v do not mention %q", result.Reasons, tc.contains)
			}
		})
	}
}

func TestPlacementGateRecheckOutcomes(t *testing.T) {
	cases := []struct {
		name       string
		recheck    PlacementRecheckResult
		recheckErr error
		want       PlacementDecision
		contains   string
	}{
		{"source generation changed", PlacementRecheckResult{Decision: PlacementRefuse, Reasons: []string{"source generation changed"}}, nil, PlacementRefuse, "source generation changed"},
		{"recheck unknown", PlacementRecheckResult{Decision: PlacementUnknown, Reasons: []string{"generation not observed"}}, nil, PlacementUnknown, "generation not observed"},
		{"recheck error", PlacementRecheckResult{}, errors.New("source authority unreachable"), PlacementUnknown, "source authority unreachable"},
		{"zero-value recheck is not admit", PlacementRecheckResult{}, nil, PlacementUnknown, "destination admission recheck"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newGateHarness(t, "host-a")
			h.recheck, h.recheckErr = tc.recheck, tc.recheckErr
			result := h.evaluate()
			requireDecision(t, result, tc.want)
			requireCalls(t, h.calls, "policy:host-a", "qualify:host-a", "recheck:host-a")
			if !strings.Contains(strings.Join(result.Reasons, "\n"), tc.contains) {
				t.Fatalf("reasons %v do not mention %q", result.Reasons, tc.contains)
			}
		})
	}
}

func TestPlacementGateAdmitsOnlyAfterAllCollaborators(t *testing.T) {
	h := newGateHarness(t, "host-b")
	result := h.evaluate()
	requireDecision(t, result, PlacementAdmit)
	requireCalls(t, h.calls, "policy:host-b", "qualify:host-b", "recheck:host-b")

	if result.Host != "host-b" {
		t.Fatalf("host = %q, want host-b", result.Host)
	}
	if want := placementTestNow.Add(10 * time.Minute); !result.ValidUntil.Equal(want) {
		t.Fatalf("valid until = %s, want the qualification expiry %s", result.ValidUntil, want)
	}
	if result.RequestSHA256 != strings.Repeat("a", 64) {
		t.Fatalf("request digest = %q, want the one the SDK reported", result.RequestSHA256)
	}

	// Qualification receives the original intent, job and retained command.
	if len(h.qualifyIntents) != 1 || h.qualifyIntents[0] != h.intent || h.qualifyJobs[0] != placementTestJobID || h.qualifyCommands[0] != placementTestCommand {
		t.Fatalf("qualify args = %v %v %v", h.qualifyIntents, h.qualifyJobs, h.qualifyCommands)
	}

	// The recheck is bound to the original job and idempotency key, not to the
	// candidate's own request.
	wantBinding := h.intent.SDKRequest.Binding
	wantBinding.JobID = placementTestJobID
	if len(h.recheckBindings) != 1 || h.recheckBindings[0] != wantBinding {
		t.Fatalf("recheck binding = %+v, want %+v", h.recheckBindings, wantBinding)
	}

	// The immutable intent is never rewritten to carry the candidate.
	if h.intent.SDKRequest.Binding.JobID != "" || h.intent.SDKRequest.Candidate.Host != "host-a" {
		t.Fatalf("gate mutated the immutable intent: %+v", h.intent.SDKRequest)
	}
}

func TestPlacementGateRejectsInvalidInputWithoutCalls(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(h *gateHarness, in *PlacementGateInput)
	}{
		{"empty job id", func(_ *gateHarness, in *PlacementGateInput) { in.JobID = "" }},
		{"empty host", func(_ *gateHarness, in *PlacementGateInput) { in.Host = "  " }},
		{"zero evaluation time", func(_ *gateHarness, in *PlacementGateInput) { in.Now = time.Time{} }},
		{"intent bound to another job", func(h *gateHarness, in *PlacementGateInput) {
			bound := *h.intent
			bound.SDKRequest.Binding.JobID = "wj99"
			in.Intent = &bound
		}},
		{"invalid intent", func(h *gateHarness, in *PlacementGateInput) {
			broken := *h.intent
			broken.Candidates = nil
			in.Intent = &broken
		}},
		{"missing policy collaborator", func(_ *gateHarness, in *PlacementGateInput) { in.Policy = nil }},
		{"missing qualify collaborator", func(_ *gateHarness, in *PlacementGateInput) { in.Qualify = nil }},
		{"missing recheck collaborator", func(_ *gateHarness, in *PlacementGateInput) { in.Recheck = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newGateHarness(t, "host-a")
			in := h.input()
			tc.mutate(h, &in)
			result, err := EvaluatePlacementGate(context.Background(), in)
			if err == nil {
				t.Fatalf("invalid input accepted: %+v", result)
			}
			requireDecision(t, result, PlacementUnknown)
			requireCalls(t, h.calls)
		})
	}
}
