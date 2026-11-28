package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/r2"
	"github.com/spf13/cobra"
)

type fakeR2RemoveClient struct {
	objects map[string]r2.ObjectInfo
	deleted []string
	headErr map[string]error
}

func (f *fakeR2RemoveClient) Bucket() string { return "scratch-bucket" }
func (f *fakeR2RemoveClient) HeadObject(_ context.Context, key string) (*r2.ObjectInfo, error) {
	if err := f.headErr[key]; err != nil {
		return nil, err
	}
	info, ok := f.objects[key]
	if !ok {
		return nil, errors.New("not found")
	}
	copy := info
	return &copy, nil
}
func (f *fakeR2RemoveClient) DeleteObject(_ context.Context, key string) error {
	f.deleted = append(f.deleted, key)
	delete(f.objects, key)
	return nil
}

type fakeR2Presence struct {
	result presenceResult
	err    error
	reason string
}

func (f *fakeR2Presence) Check(_ context.Context, reason string) (presenceResult, error) {
	f.reason = reason
	return f.result, f.err
}

func setupR2RemoveTest(t *testing.T) {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	oldNow, oldPresence := r2RemoveNow, r2RemovePresence
	r2RemoveNow = func() time.Time { return time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC) }
	t.Cleanup(func() { r2RemoveNow, r2RemovePresence = oldNow, oldPresence })
}

func removeFake() *fakeR2RemoveClient {
	return &fakeR2RemoveClient{objects: map[string]r2.ObjectInfo{
		"history-speedtest/a/payload.bin": {Key: "history-speedtest/a/payload.bin", SizeBytes: 50 << 20, ETag: "etag-a"},
		"history-speedtest/b/payload.bin": {Key: "history-speedtest/b/payload.bin", SizeBytes: 50 << 20, ETag: "etag-b"},
	}}
}

func TestR2RemoveAllowlistIsDefaultDenyAndRejectsManagedOverlap(t *testing.T) {
	setupR2RemoveTest(t)
	client := removeFake()
	defaultPrefixes := config.DefaultConfig().R2.DeletablePrefixes
	if _, err := makeR2RemovePlan(context.Background(), client, []string{"history-speedtest/a/payload.bin"}, defaultPrefixes, false, r2RemoveNow()); err == nil || !strings.Contains(err.Error(), "allowed") {
		t.Fatalf("outside-default-prefix plan error = %v, want allowlist refusal", err)
	}
	if _, err := makeR2RemovePlan(context.Background(), client, []string{"jobs/1/output"}, []string{"jobs/"}, false, r2RemoveNow()); err == nil || !strings.Contains(err.Error(), "overlaps Weft-managed") {
		t.Fatalf("managed-overlap prefix error = %v, want config refusal", err)
	}
	if _, err := makeR2RemovePlan(context.Background(), client, []string{"history-speedtest/a/payload.bin"}, nil, false, r2RemoveNow()); err == nil {
		t.Fatal("empty allowlist allowed deletion")
	}
	for _, prefixes := range [][]string{{""}, {"scratch"}, {"jobs/private/"}} {
		if err := validateR2RemovePrefixes(prefixes); err == nil {
			t.Errorf("invalid or managed-overlapping prefixes %q accepted", prefixes)
		}
	}
}

func TestR2RemovePlansOnlyAllowedPrefixesAndRecordsMatch(t *testing.T) {
	setupR2RemoveTest(t)
	client := removeFake()
	plan, err := makeR2RemovePlan(context.Background(), client, []string{"history-speedtest/a/payload.bin"}, []string{"history-speedtest/"}, false, r2RemoveNow())
	if err != nil {
		t.Fatal(err)
	}
	if got := plan.Keys[0].AllowedPrefix; got != "history-speedtest/" {
		t.Fatalf("recorded allowed prefix = %q, want history-speedtest/", got)
	}
	if err := validateR2RemovePlan(plan); err != nil {
		t.Fatalf("valid allowed-prefix plan rejected: %v", err)
	}
}

func TestMakeR2RemovePlanRefusesMissingAndCaps(t *testing.T) {
	setupR2RemoveTest(t)
	client := removeFake()
	if _, err := makeR2RemovePlan(context.Background(), client, []string{"missing/key"}, []string{"missing/"}, true, r2RemoveNow()); err == nil {
		t.Fatal("missing key allowed")
	}
	big := &fakeR2RemoveClient{objects: map[string]r2.ObjectInfo{"scratch/large": {Key: "scratch/large", SizeBytes: r2RemoveMaxBytes + 1, ETag: "large"}}}
	if _, err := makeR2RemovePlan(context.Background(), big, []string{"scratch/large"}, []string{"scratch/"}, false, r2RemoveNow()); err == nil || !strings.Contains(err.Error(), "cap") {
		t.Fatalf("cap overrun error = %v", err)
	}
	if _, err := makeR2RemovePlan(context.Background(), big, []string{"scratch/large"}, []string{"scratch/"}, true, r2RemoveNow()); err != nil {
		t.Fatalf("explicit cap override: %v", err)
	}
	atByteCap := &fakeR2RemoveClient{objects: map[string]r2.ObjectInfo{"scratch/limit": {Key: "scratch/limit", SizeBytes: r2RemoveMaxBytes, ETag: "at-limit"}}}
	if _, err := makeR2RemovePlan(context.Background(), atByteCap, []string{"scratch/limit"}, []string{"scratch/"}, false, r2RemoveNow()); err != nil {
		t.Fatalf("plan exactly at byte cap: %v", err)
	}
	many := &fakeR2RemoveClient{objects: make(map[string]r2.ObjectInfo, r2RemoveMaxCount+1)}
	keys := make([]string, 0, r2RemoveMaxCount+1)
	for i := 0; i <= r2RemoveMaxCount; i++ {
		key := fmt.Sprintf("scratch/%d", i)
		keys = append(keys, key)
		many.objects[key] = r2.ObjectInfo{Key: key, SizeBytes: 0, ETag: "etag"}
	}
	if _, err := makeR2RemovePlan(context.Background(), many, keys, []string{"scratch/"}, false, r2RemoveNow()); err == nil || !strings.Contains(err.Error(), "cap") {
		t.Fatalf("count cap overrun error = %v", err)
	}
}

func saveTestPlan(t *testing.T, client *fakeR2RemoveClient) r2RemovePlan {
	t.Helper()
	plan, err := makeR2RemovePlan(context.Background(), client, []string{"history-speedtest/a/payload.bin", "history-speedtest/b/payload.bin"}, []string{"history-speedtest/"}, false, r2RemoveNow())
	if err != nil {
		t.Fatal(err)
	}
	if err := saveR2RemovePlan(plan); err != nil {
		t.Fatal(err)
	}
	return plan
}

func applyTestPlan(t *testing.T, client *fakeR2RemoveClient, plan r2RemovePlan, presence *fakeR2Presence) error {
	t.Helper()
	r2RemovePresence = presence
	return applyR2Remove(context.Background(), nilWriterCommand(), client, plan.ID)
}

func nilWriterCommand() *cobra.Command { c := &cobra.Command{}; c.SetOut(io.Discard); return c }

func TestApplyR2RemoveRefusesExpiredTamperedConsumed(t *testing.T) {
	for _, scenario := range []string{"expired", "tampered", "protected", "consumed"} {
		t.Run(scenario, func(t *testing.T) {
			setupR2RemoveTest(t)
			client := removeFake()
			plan := saveTestPlan(t, client)
			dir, _ := r2RemoveDir()
			switch scenario {
			case "expired":
				r2RemoveNow = func() time.Time { return plan.ExpiresAt.Add(time.Second) }
			case "tampered":
				p := filepath.Join(dir, plan.ID+".json")
				data, _ := os.ReadFile(p)
				var edited r2RemovePlan
				_ = json.Unmarshal(data, &edited)
				edited.Keys[0].ETag = "tampered"
				data, _ = json.Marshal(edited)
				_ = os.WriteFile(p, data, 0o600)
			case "protected":
				p := filepath.Join(dir, plan.ID+".json")
				data, _ := os.ReadFile(p)
				var edited r2RemovePlan
				_ = json.Unmarshal(data, &edited)
				edited.Keys[0].Key = "jobs/1/runs/1/outputs/result.bin"
				edited.Hash, _ = hashR2RemovePlan(edited)
				data, _ = json.Marshal(edited)
				_ = os.WriteFile(p, data, 0o600)
			case "consumed":
				_ = os.WriteFile(filepath.Join(dir, plan.ID+".consumed"), []byte(plan.Hash), 0o600)
			}
			presence := &fakeR2Presence{result: presenceApproved}
			err := applyTestPlan(t, client, plan, presence)
			want := map[string]string{"expired": "expired", "tampered": "integrity", "protected": "invalid allowed prefix", "consumed": "consumed"}[scenario]
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("apply error = %v, want %q", err, want)
			}
			if len(client.deleted) != 0 {
				t.Fatalf("deleted %v", client.deleted)
			}
		})
	}
}

func TestApplyR2RemoveRefusesPresenceAndETagDrift(t *testing.T) {
	for _, scenario := range []string{"denied", "unavailable", "etag drift"} {
		t.Run(scenario, func(t *testing.T) {
			setupR2RemoveTest(t)
			client := removeFake()
			plan := saveTestPlan(t, client)
			presence := &fakeR2Presence{result: presenceApproved}
			switch scenario {
			case "denied":
				presence.result = presenceDenied
			case "unavailable":
				presence.result = presenceUnavailable
			case "etag drift":
				info := client.objects[plan.Keys[0].Key]
				info.ETag = "new-etag"
				client.objects[plan.Keys[0].Key] = info
			}
			err := applyTestPlan(t, client, plan, presence)
			want := map[string]string{"denied": "denied", "unavailable": "unavailable", "etag drift": "changed since planning"}[scenario]
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("apply error = %v, want %q", err, want)
			}
			if len(client.deleted) != 0 {
				t.Fatalf("deleted %v", client.deleted)
			}
			if !strings.Contains(presence.reason, " (plan "+plan.ID[:8]+")") {
				t.Fatalf("presence reason %q omits shortened plan ID", presence.reason)
			}
		})
	}
}

func TestR2RemovePresenceText(t *testing.T) {
	plan := r2RemovePlan{
		ID:     "a6372ae4deadbeef",
		Bucket: "weft-results",
		Keys:   []r2RemoveEntry{{}, {}},
		Bytes:  104857600,
	}
	const wantDescription = "delete 2 objects (100.0 MiB) from R2 bucket weft-results"
	if got := r2RemovePresenceDescription(plan); got != wantDescription {
		t.Fatalf("presence description = %q, want %q", got, wantDescription)
	}
	const wantReason = "delete 2 objects (100.0 MiB) from R2 bucket weft-results with weft r2 rm (plan a6372ae4)"
	if got := fmt.Sprintf("%s with weft r2 rm (plan %.8s)", r2RemovePresenceDescription(plan), plan.ID); got != wantReason {
		t.Fatalf("presence reason = %q, want %q", got, wantReason)
	}
}

func TestApplyR2RemoveAnnouncesTouchIDPrompt(t *testing.T) {
	setupR2RemoveTest(t)
	client := removeFake()
	plan := saveTestPlan(t, client)
	presence := &fakeR2Presence{result: presenceDenied}
	r2RemovePresence = presence
	var stderr strings.Builder
	cmd := &cobra.Command{}
	cmd.SetOut(io.Discard)
	cmd.SetErr(&stderr)
	if err := applyR2Remove(context.Background(), cmd, client, plan.ID); err == nil {
		t.Fatal("apply succeeded despite denied presence")
	}
	want := `Touch ID prompt from "weft": approve to delete 2 objects (100.0 MiB) from R2 bucket scratch-bucket` + "\n"
	if stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
	if !strings.HasSuffix(presence.reason, " with weft r2 rm (plan "+plan.ID[:8]+")") {
		t.Fatalf("presence reason = %q, want full tool name and shortened plan id", presence.reason)
	}
}

func TestApplyR2RemoveDeletesPlannedKeysAndAudits(t *testing.T) {
	setupR2RemoveTest(t)
	client := removeFake()
	unplanned := r2.ObjectInfo{Key: "history-speedtest/unplanned/payload.bin", SizeBytes: 7, ETag: "unplanned"}
	client.objects[unplanned.Key] = unplanned
	plan := saveTestPlan(t, client)
	presence := &fakeR2Presence{result: presenceApproved}
	if err := applyTestPlan(t, client, plan, presence); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(client.deleted, ","); got != "history-speedtest/a/payload.bin,history-speedtest/b/payload.bin" {
		t.Fatalf("deleted keys = %s", got)
	}
	if got := client.objects[unplanned.Key]; got != unplanned {
		t.Fatalf("unplanned object changed: got %+v, want %+v", got, unplanned)
	}
	dir, _ := r2RemoveDir()
	data, err := os.ReadFile(filepath.Join(dir, "audit.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("audit has %d entries, want prepared and success: %s", len(lines), data)
	}
	var audit r2RemoveAudit
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &audit); err != nil {
		t.Fatal(err)
	}
	if audit.PlanHash != plan.Hash || audit.Outcome != "success" || audit.Bytes != 100<<20 || len(audit.Keys) != 2 {
		t.Fatalf("audit = %+v", audit)
	}
	if _, err := os.Stat(filepath.Join(dir, plan.ID+".consumed")); err != nil {
		t.Fatalf("plan not consumed: %v", err)
	}
}
