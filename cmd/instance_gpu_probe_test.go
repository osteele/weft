package cmd

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

func TestFormatInstanceGPUProbe(t *testing.T) {
	c := &db.Launch{ID: 1}
	if got := formatInstanceGPUProbe(c); !strings.Contains(got, "not recorded") || instanceGPUProbeJSON(c).GPUProbe != nil {
		t.Fatalf("missing probe: %q", got)
	}
	missing, _ := json.Marshal(instanceGPUProbeJSON(c))
	if !strings.Contains(string(missing), `"gpu_probe":null`) {
		t.Fatalf("missing JSON: %s", missing)
	}
	c.GPUProbe = &compat.GPUProbe{Status: "ok", DriverVersion: "570.133.07", CUDADriverVersion: "12.8", GPUs: []compat.ProbedGPU{{Name: "RTX 4090", ComputeCapability: "8.9"}}}
	recorded, _ := json.Marshal(instanceGPUProbeJSON(c))
	if !strings.Contains(string(recorded), `"driver_version":"570.133.07"`) {
		t.Fatalf("recorded JSON: %s", recorded)
	}
	got := formatInstanceGPUProbe(c)
	if !strings.Contains(got, "570.133.07") || !strings.Contains(got, "12.8") || !strings.Contains(got, "RTX 4090") || !strings.Contains(got, "sm_8.9") {
		t.Fatalf("recorded probe: %q", got)
	}
	c.GPUProbe = &compat.GPUProbe{Status: "ok", DriverVersion: "550.127.05"}
	if got := formatInstanceGPUProbe(c); !strings.Contains(got, "CUDA driver API not recorded") {
		t.Fatalf("partial pre-agent observation fabricated CUDA support: %q", got)
	}
}

func TestInstanceInfoJSONRejectsInventoryHost(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.SaveCachedHostInfo(database, &db.CachedHostInfo{Name: "host-alpha", LastUpdated: 123}); err != nil {
		t.Fatal(err)
	}
	previousJSON := instanceInfoJSON
	instanceInfoJSON = true
	t.Cleanup(func() { instanceInfoJSON = previousJSON })

	var commandErr error
	out := captureStdout(t, func() {
		commandErr = runInstanceStatus(&cobra.Command{}, []string{"host-alpha"})
	})
	if commandErr == nil || out != "" {
		t.Fatalf("JSON mode must reject inventory hosts without human output: err=%v stdout=%q", commandErr, out)
	}
}
