package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/ui/terminal"
)

// instanceGPUProbeSchemaVersion identifies the instance JSON object emitted by
// `weft instance info --json`, top-level `weft info wi... --json`, and embedded
// in `weft instance diagnose --json`. Lifetime and billing fields are nullable;
// consumers treat an absent field like null (unknown).
const instanceGPUProbeSchemaVersion = "weft.instance.gpu-probe/v1"

type instanceGPUProbeOutput struct {
	SchemaVersion string           `json:"schema_version"`
	InstanceID    int64            `json:"instance_id"`
	Provider      string           `json:"provider"`
	Status        string           `json:"status"`
	GPUProbe      *compat.GPUProbe `json:"gpu_probe"` // null means not recorded

	// Lifetime and billing use the same evidence and calculation as text
	// instance info (terminal.ObserveLaunch). Every value is null when its
	// evidence is unknown; unknown is never reported as zero.
	LaunchedAt     *string  `json:"launched_at"`       // RFC3339 UTC; null when not recorded
	EndedAt        *string  `json:"ended_at"`          // RFC3339 UTC; null while active or not recorded
	UptimeSeconds  *int64   `json:"uptime_seconds"`    // null means lifetime is unknown
	RateUSDPerHour *float64 `json:"rate_usd_per_hour"` // null means rate is unknown
	RateBasis      *string  `json:"rate_basis"`        // provider_live | recorded_rate | null
	CostUSD        *float64 `json:"cost_usd"`          // null means cost is unknown
	CostBasis      *string  `json:"cost_basis"`        // rate_x_uptime | recorded_spend | null
}

func instanceGPUProbeJSON(ci *db.Launch, live *cloud.Instance) instanceGPUProbeOutput {
	obs := terminal.ObserveLaunch(ci, live, time.Now())
	var uptime *int64
	if obs.Uptime != nil {
		seconds := int64(obs.Uptime.Seconds())
		uptime = &seconds
	}
	return instanceGPUProbeOutput{
		SchemaVersion: instanceGPUProbeSchemaVersion, InstanceID: ci.ID, Provider: ci.Provider, Status: ci.Status,
		GPUProbe:   ci.GPUProbe,
		LaunchedAt: instanceJSONUnixTime(ci.LaunchedAt), EndedAt: instanceJSONUnixTime(ci.EndedAt),
		UptimeSeconds:  uptime,
		RateUSDPerHour: obs.Rate, RateBasis: instanceJSONBasis(obs.Rate != nil, obs.RateBasis),
		CostUSD: obs.Cost, CostBasis: instanceJSONBasis(obs.Cost != nil, obs.CostBasis),
	}
}

func instanceJSONUnixTime(t *int64) *string {
	if t == nil || *t <= 0 {
		return nil
	}
	s := time.Unix(*t, 0).UTC().Format(time.RFC3339)
	return &s
}

func instanceJSONBasis(known bool, basis string) *string {
	if !known || basis == "" {
		return nil
	}
	return &basis
}

// hydrateInstanceGPUProbe covers short-lived rentals that terminate before
// the running-state sync sees the bootstrap upload. R2 failures are not
// evidence of an absent GPU, so reads remain best-effort.
func hydrateInstanceGPUProbe(database *sql.DB, ci *db.Launch) error {
	if ci == nil || ci.GPUProbe != nil {
		return nil
	}
	client, err := newR2ClientFromConfig()
	if err != nil {
		return err
	}
	if client == nil {
		return fmt.Errorf("R2 is unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	data, err := client.GetObject(ctx, r2keys.InstanceGPUProbe(ci.ID))
	if r2.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var p compat.GPUProbe
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("decode GPU probe: %w", err)
	}
	if err := p.Validate(); err != nil {
		return err
	}
	if database != nil {
		if err := db.RecordLaunchGPUProbe(database, ci.ID, p); err != nil {
			return err
		}
	}
	ci.GPUProbe = &p
	return nil
}

func formatInstanceGPUProbe(ci *db.Launch) string {
	if ci == nil || ci.GPUProbe == nil {
		return "  GPU probe: not recorded\n"
	}
	p := ci.GPUProbe
	switch p.Status {
	case "not_applicable":
		return "  GPU probe: not applicable (CPU-only)\n"
	case "failed":
		return fmt.Sprintf("  GPU probe: failed (%s)\n", p.Error)
	case "ok":
		var b strings.Builder
		cuda := p.CUDADriverVersion
		if cuda == "" {
			cuda = "not recorded"
		}
		fmt.Fprintf(&b, "  Driver: %s (CUDA driver API %s)\n", p.DriverVersion, cuda)
		for i, gpu := range p.GPUs {
			fmt.Fprintf(&b, "  GPU %d: %s (sm_%s)\n", i, gpu.Name, gpu.ComputeCapability)
		}
		return b.String()
	default:
		return "  GPU probe: not recorded\n"
	}
}
