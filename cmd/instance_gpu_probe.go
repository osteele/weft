package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

type instanceGPUProbeOutput struct {
	SchemaVersion string           `json:"schema_version"`
	InstanceID    int64            `json:"instance_id"`
	Provider      string           `json:"provider"`
	Status        string           `json:"status"`
	GPUProbe      *compat.GPUProbe `json:"gpu_probe"` // null means not recorded
}

func instanceGPUProbeJSON(ci *db.Launch) instanceGPUProbeOutput {
	return instanceGPUProbeOutput{SchemaVersion: "weft.instance.gpu-probe/v1", InstanceID: ci.ID, Provider: ci.Provider, Status: ci.Status, GPUProbe: ci.GPUProbe}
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
