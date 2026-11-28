package placementintent

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestSDKAdmissionDoesNotReplaceConsumerAdmission(t *testing.T) {
	for _, mutate := range []struct {
		name   string
		change func(*qualificationResponse)
	}{
		{"refused", func(r *qualificationResponse) { r.Decision = "refuse" }},
		{"unknown", func(r *qualificationResponse) { r.Decision = "unknown" }},
		{"other-host", func(r *qualificationResponse) { r.Host = "outside-pool" }},
		{"other-job", func(r *qualificationResponse) { r.Binding.JobID = "wj124" }},
		{"other-context", func(r *qualificationResponse) { r.Binding.ContextSHA256 = strings.Repeat("f", 64) }},
		{"other-request", func(r *qualificationResponse) { r.RequestSHA256 = strings.Repeat("e", 64) }},
		{"extended-evidence", func(r *qualificationResponse) { r.ValidUntil = time.Unix(1800000300, 0).UTC().Format(time.RFC3339Nano) }},
		{"expired", func(r *qualificationResponse) { r.ValidUntil = time.Unix(1799999999, 0).UTC().Format(time.RFC3339Nano) }},
	} {
		t.Run(mutate.name, func(t *testing.T) {
			intent := originalIntent(t)
			now := time.Unix(1800000000, 0)
			proof, err := qualify(context.Background(), intent, "wj123", "worker --task original", "host-beta", func() time.Time { return now }, qualificationTransport(t, intent, now, mutate.change))
			if err == nil || proof != nil {
				t.Fatalf("SDK-only or mismatched consumer admission authorized placement: proof=%+v error=%v", proof, err)
			}
		})
	}
}

func TestDualAdmissionCannotOutliveOriginalEvidenceOrChangeCandidate(t *testing.T) {
	intent := originalIntent(t)
	now := time.Unix(1800000000, 0)
	proof, err := qualify(context.Background(), intent, "wj123", "worker --task original", "host-beta", func() time.Time { return now }, qualificationTransport(t, intent, now, nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := proof.CurrentFor(intent, "wj123", "host-beta", now); err != nil {
		t.Fatal(err)
	}
	if err := proof.CurrentFor(intent, "wj123", "host-beta", now.Add(2*time.Minute)); err == nil {
		t.Fatal("placement proof survived its original lease")
	}
	if err := proof.CurrentFor(intent, "wj123", "host-alpha", now); err == nil {
		t.Fatal("one candidate's admission was reused for another allowed host")
	}
	if err := proof.CurrentFor(intent, "wj124", "host-beta", now); err == nil {
		t.Fatal("placement proof was reused for another logical job")
	}
}

// This fixture replaces only external CLI transport. Native SDK/consumer
// evidence interpretation stays with those producers, not this package.
func qualificationTransport(t *testing.T, intent *Intent, now time.Time, mutateConsumer func(*qualificationResponse)) qualificationCommand {
	t.Helper()
	request, err := intent.RequestFor("wj123", "host-beta")
	if err != nil {
		t.Fatal(err)
	}
	sdk := qualificationResponse{
		SchemaVersion: "agent-execution.placement-qualification/v1",
		Component:     "agent-execution", ConsumerAdmission: "not_evaluated", Decision: "admit",
		Binding: request.Binding, Host: request.Candidate.Host,
		RequestSHA256: strings.Repeat("d", 64), ValidUntil: now.Add(2 * time.Minute).UTC().Format(time.RFC3339Nano),
		Reasons: json.RawMessage(`[{"code":"original_policy_unbound","detail":"Native consumer evaluates its original admission policy"}]`),
	}
	sdkJSON, err := json.Marshal(sdk)
	if err != nil {
		t.Fatal(err)
	}
	return func(_ context.Context, executable string, _ []string, input []byte) ([]byte, error) {
		if executable == "agent-execution" {
			var received Request
			if err := json.Unmarshal(input, &received); err != nil {
				t.Fatal(err)
			}
			if received.Binding != request.Binding || received.Candidate != request.Candidate || string(received.Limits) != string(request.Limits) || string(received.Worker) != string(request.Worker) {
				t.Fatal("qualification altered original source, limits or logical binding")
			}
			return sdkJSON, nil
		}
		if executable != intent.Consumer {
			t.Fatalf("qualification executed unexpected consumer %q", executable)
		}
		var received struct {
			Response json.RawMessage `json:"sdk_response"`
			Context  json.RawMessage `json:"consumer_context"`
		}
		if err := json.Unmarshal(input, &received); err != nil {
			t.Fatal(err)
		}
		if string(received.Response) != string(sdkJSON) || string(received.Context) != string(intent.ConsumerContext) {
			t.Fatal("consumer did not receive original SDK response and retained producer context")
		}
		consumer := sdk
		consumer.SchemaVersion = intent.Consumer + ".placement-qualification/v1"
		consumer.ValidUntil = now.Add(time.Minute).UTC().Format(time.RFC3339Nano)
		if mutateConsumer != nil {
			mutateConsumer(&consumer)
		}
		return json.Marshal(consumer)
	}
}
