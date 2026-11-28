package cmd

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
)

// executeTopLevelInfo runs `weft info <args>` through the root command and
// returns process stdout (text instance info) and Cobra's out writer (JSON).
func executeTopLevelInfo(t *testing.T, args []string) (stdout string, cobraOut string) {
	t.Helper()
	previousArgs := rootCmd.Flags().Args()
	previousInfoJSON, previousInstanceJSON := jobInfoJSON, instanceInfoJSON
	previousNoSync := jobInfoNoSync
	previousOut, previousErr := rootCmd.OutOrStdout(), rootCmd.ErrOrStderr()
	t.Cleanup(func() {
		rootCmd.SetArgs(previousArgs)
		rootCmd.SetOut(previousOut)
		rootCmd.SetErr(previousErr)
		jobInfoJSON, instanceInfoJSON = previousInfoJSON, previousInstanceJSON
		jobInfoNoSync = previousNoSync
	})
	// Cobra does not reset bool flags between executions.
	jobInfoJSON, jobInfoNoSync = false, false
	var out bytes.Buffer
	rootCmd.SetOut(&out)
	rootCmd.SetErr(io.Discard)
	rootCmd.SetArgs(append([]string{"info"}, args...))
	captureStderr(t, func() {
		stdout = captureStdout(t, func() {
			if _, err := rootCmd.ExecuteC(); err != nil {
				t.Fatalf("execute weft info %v: %v", args, err)
			}
		})
	})
	return stdout, out.String()
}

type instanceInfoJSONFixture struct {
	name        string
	provider    string
	rateCents   int
	launchedAt  *int64
	endedAt     *int64
	spendCents  int
	probe       *compat.GPUProbe
	id          int64
	wantUptime  *int64
	wantRate    *float64
	wantCost    *float64
	wantRateSrc *string
	wantCostSrc *string
}

func infoJSONInt64(v int64) *int64     { return &v }
func infoJSONFloat(v float64) *float64 { return &v }
func infoJSONString(v string) *string  { return &v }
func infoJSONApprox(a, b float64) bool { return a-b < 1e-9 && b-a < 1e-9 }

// infoJSONValue dereferences an optional fixture/JSON value, keeping nil
// (unknown) distinct from any zero value.
func infoJSONValue[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

// TestTopLevelInfoInstanceJSONDispatch is the wb244 regression: the JSON
// instance object exposes the same retained lifetime/billing evidence that
// text instance info prints, and unknown evidence stays null rather than 0.
func TestTopLevelInfoInstanceJSONDispatch(t *testing.T) {
	database := db.SetupTestDB(t)
	probe := compat.GPUProbe{Status: "ok", DriverVersion: "570.133.07", CUDADriverVersion: "12.8", GPUs: []compat.ProbedGPU{{Name: "RTX 4090", ComputeCapability: "8.9"}}}
	fixtures := []*instanceInfoJSONFixture{
		{
			// The wb244 report: 5m37s at $0.49/hr, cost $0.05.
			name: "recorded rate and lifetime", provider: "vastai", rateCents: 49,
			launchedAt: infoJSONInt64(1_000), endedAt: infoJSONInt64(1_337), probe: &probe,
			wantUptime: infoJSONInt64(337), wantRate: infoJSONFloat(0.49), wantCost: infoJSONFloat(337.0 / 3600.0 * 0.49),
			wantRateSrc: infoJSONString("recorded_rate"), wantCostSrc: infoJSONString("rate_x_uptime"),
		},
		{
			name: "recorded spend without lifetime", provider: "runpod", spendCents: 123,
			wantCost: infoJSONFloat(1.23), wantCostSrc: infoJSONString("recorded_spend"),
		},
		{
			name: "recorded rate without lifetime", provider: "vastai", rateCents: 30,
			wantRate: infoJSONFloat(0.30), wantRateSrc: infoJSONString("recorded_rate"),
		},
		{
			name: "no billing evidence", provider: "runpod",
		},
	}
	var args []string
	for _, f := range fixtures {
		id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: f.provider, CostPerHourCents: f.rateCents})
		if err != nil {
			t.Fatalf("%s: create instance: %v", f.name, err)
		}
		f.id = id
		// CreateLaunch does not record lifetime; persist the evidence the
		// running/terminal transitions record in production.
		if _, err := database.Exec(`UPDATE launches SET launched_at = ?, ended_at = COALESCE(?, ended_at) WHERE id = ?`, infoJSONValue(f.launchedAt), infoJSONValue(f.endedAt), id); err != nil {
			t.Fatalf("%s: persist lifetime: %v", f.name, err)
		}
		if f.spendCents > 0 {
			if err := db.SetLaunchActualSpend(database, id, f.spendCents); err != nil {
				t.Fatalf("%s: persist spend: %v", f.name, err)
			}
		}
		if f.probe != nil {
			if err := db.RecordLaunchGPUProbe(database, id, *f.probe); err != nil {
				t.Fatalf("%s: persist GPU probe: %v", f.name, err)
			}
		}
		args = append(args, ids.FormatInstanceID(id))
	}

	_, jsonOut := executeTopLevelInfo(t, append(append([]string(nil), args...), "--json", "--no-sync"))
	decoder := json.NewDecoder(strings.NewReader(jsonOut))
	for _, f := range fixtures {
		var raw map[string]json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			t.Fatalf("%s: decode JSONL object: %v; output: %s", f.name, err, jsonOut)
		}
		for _, field := range []string{"schema_version", "instance_id", "provider", "status", "gpu_probe", "launched_at", "ended_at", "uptime_seconds", "rate_usd_per_hour", "rate_basis", "cost_usd", "cost_basis"} {
			if _, ok := raw[field]; !ok {
				t.Errorf("%s: JSON omits %q; unknown values must be explicit null: %s", f.name, field, jsonOut)
			}
		}
		var got struct {
			SchemaVersion  string           `json:"schema_version"`
			InstanceID     int64            `json:"instance_id"`
			Provider       string           `json:"provider"`
			Status         string           `json:"status"`
			GPUProbe       *compat.GPUProbe `json:"gpu_probe"`
			LaunchedAt     *string          `json:"launched_at"`
			UptimeSeconds  *int64           `json:"uptime_seconds"`
			RateUSDPerHour *float64         `json:"rate_usd_per_hour"`
			RateBasis      *string          `json:"rate_basis"`
			CostUSD        *float64         `json:"cost_usd"`
			CostBasis      *string          `json:"cost_basis"`
		}
		encoded, _ := json.Marshal(raw)
		if err := json.Unmarshal(encoded, &got); err != nil {
			t.Fatalf("%s: decode typed object: %v", f.name, err)
		}
		if got.SchemaVersion != "weft.instance.gpu-probe/v1" {
			t.Errorf("%s: schema_version = %q, want the published weft.instance.gpu-probe/v1", f.name, got.SchemaVersion)
		}
		if got.InstanceID != f.id || got.Provider != f.provider || got.Status != db.LaunchStatusCompleted {
			t.Errorf("%s: identity = %d/%s/%s, want %d/%s/%s", f.name, got.InstanceID, got.Provider, got.Status, f.id, f.provider, db.LaunchStatusCompleted)
		}
		if (f.probe == nil) != (got.GPUProbe == nil) || (got.GPUProbe != nil && (got.GPUProbe.DriverVersion != f.probe.DriverVersion || len(got.GPUProbe.GPUs) != 1)) {
			t.Errorf("%s: gpu_probe = %+v, want %+v", f.name, got.GPUProbe, f.probe)
		}
		if f.launchedAt == nil {
			if got.LaunchedAt != nil {
				t.Errorf("%s: launched_at = %q, want null", f.name, *got.LaunchedAt)
			}
		} else if got.LaunchedAt == nil || *got.LaunchedAt != "1970-01-01T00:16:40Z" {
			t.Errorf("%s: launched_at = %v, want 1970-01-01T00:16:40Z", f.name, infoJSONValue(got.LaunchedAt))
		}
		if infoJSONValue(got.UptimeSeconds) != infoJSONValue(f.wantUptime) {
			t.Errorf("%s: uptime_seconds = %v, want %v", f.name, infoJSONValue(got.UptimeSeconds), infoJSONValue(f.wantUptime))
		}
		for _, metric := range []struct {
			field     string
			got, want *float64
		}{{"rate_usd_per_hour", got.RateUSDPerHour, f.wantRate}, {"cost_usd", got.CostUSD, f.wantCost}} {
			if (metric.got == nil) != (metric.want == nil) || (metric.got != nil && !infoJSONApprox(*metric.got, *metric.want)) {
				t.Errorf("%s: %s = %v, want %v (unknown must be null, not 0)", f.name, metric.field, infoJSONValue(metric.got), infoJSONValue(metric.want))
			}
		}
		if infoJSONValue(got.RateBasis) != infoJSONValue(f.wantRateSrc) || infoJSONValue(got.CostBasis) != infoJSONValue(f.wantCostSrc) {
			t.Errorf("%s: basis = rate %v cost %v, want rate %v cost %v", f.name, infoJSONValue(got.RateBasis), infoJSONValue(got.CostBasis), infoJSONValue(f.wantRateSrc), infoJSONValue(f.wantCostSrc))
		}
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		t.Fatalf("expected exactly %d JSONL objects; extra decode error = %v; output: %s", len(fixtures), err, jsonOut)
	}
}
