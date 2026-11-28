package campaign

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/vastai"
)

// These run synthetic Vast-style search output through the production chain a
// `weft diagnose` placement analysis uses: the vastai CLI parse (gpu_ram MiB →
// GPUMemGB), the cloud adapter, offer search, the shared eligibility chain,
// and NoOffersDetail. Only the CLI binary is a stub; nothing reaches a
// provider. Vast offers report total per-GPU capacity (gpu_ram) and no free
// memory, so these lock down capacity semantics only.

// stubVastSearch publishes a fake vastai CLI that prints body for every call
// and records its arguments, and returns a cloud client backed by the real
// vastai.Client parser.
func stubVastSearch(t *testing.T, body string) (cloud.Client, string) {
	t.Helper()
	dir := t.TempDir()
	// Isolate credential lookup: the client resolves a launcher key before
	// every CLI call, and no fixture may read a developer's store.
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(dir, "secrets.json"))
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "config"))

	argsFile := filepath.Join(dir, "args.txt")
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" >>" + argsFile + "\ncat <<'JSON'\n" + body + "\nJSON\n"
	stub := filepath.Join(dir, "vastai")
	pending := stub + ".tmp"
	if err := os.WriteFile(pending, []byte(script), 0o755); err != nil {
		t.Fatalf("write stub: %v", err)
	}
	if err := os.Rename(pending, stub); err != nil {
		t.Fatalf("publish stub: %v", err)
	}
	// A child forked concurrently by another test can briefly inherit the
	// write descriptor (ETXTBSY); wait it out here rather than in the client.
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := exec.Command(stub).Run()
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.ETXTBSY) || time.Now().After(deadline) {
			t.Fatalf("stub not executable: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := os.Remove(argsFile); err != nil {
		t.Fatalf("reset stub args: %v", err)
	}
	return vastai.NewCloudClient(&vastai.Client{CLIPath: stub, CLITimeout: 30 * time.Second}), argsFile
}

func vastH100NVLSearchJSON(gpuRAMField string) string {
	var rows []string
	for _, id := range []string{"701", "702", "703"} {
		rows = append(rows, `{"id": `+id+`, "gpu_name": "H100 NVL", "num_gpus": 1, `+gpuRAMField+
			`"dph_total": 2.10, "reliability2": 0.99, "disk_space": 200.0, "cuda_max_good": 12.8, `+
			`"driver_version": "570.124.06", "datacenter": true, "machine_id": `+id+`}`)
	}
	return "[\n  " + strings.Join(rows, ",\n  ") + "\n]"
}

func h100NVLGroup(jobID int64, authorized []string) InstanceGroup {
	return InstanceGroup{
		GPUClass: "H100-NVL", GPUMemGB: 20, NumGPUs: 1,
		Jobs: []*db.Job{{ID: jobID, GPUClass: "H100-NVL", EdgeAuthorizedTargets: authorized}},
	}
}

func TestVastH100NVLAuthorizationRejectionDiagnosedAsAuthorizationNotVRAM(t *testing.T) {
	client, argsFile := stubVastSearch(t, vastH100NVLSearchJSON(`"gpu_ram": 96256, `))

	diagnosis := DiagnosePlacement([]cloud.Client{client}, h100NVLGroup(26811, []string{"host-alpha"}), nil,
		PlacementDiagnosisOptions{MinReliability: 0.85})
	exact := diagnosis.Exact
	if exact.Err != nil || exact.Offer != nil {
		t.Fatalf("exact probe = %+v, want a completed search with no admitted offer", exact)
	}
	if exact.RawCount != 3 {
		t.Fatalf("exact RawCount = %d, want the 3 parsed offers", exact.RawCount)
	}
	// No counterfactual relaxes target authorization, so none may expose a
	// candidate; the memory relaxation in particular must change nothing.
	if len(diagnosis.Counterfactuals) != 0 {
		t.Fatalf("counterfactuals = %+v, want none: authorization is not relaxed", diagnosis.Counterfactuals)
	}
	args, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("read stub args: %v", err)
	}
	// The provider query carries the 20 GiB floor as a total-capacity operand.
	if !strings.Contains(string(args), "gpu_ram>=20") {
		t.Fatalf("provider search args = %q, want gpu_ram>=20", args)
	}
}

func TestVastH100NVLReportedMiBPassesTwentyGiBTotalCapacityFloor(t *testing.T) {
	client, _ := stubVastSearch(t, vastH100NVLSearchJSON(`"gpu_ram": 96256, `))

	diagnosis := DiagnosePlacement([]cloud.Client{client}, h100NVLGroup(26812, nil), nil,
		PlacementDiagnosisOptions{MinReliability: 0.85})
	offer := diagnosis.Exact.Offer
	if offer == nil {
		t.Fatalf("exact probe = %+v, want an admitted H100 NVL offer", diagnosis.Exact)
	}
	if offer.GPUMemGB != 94 {
		t.Fatalf("GPUMemGB = %v, want 96256 MiB / 1024 = 94 GiB", offer.GPUMemGB)
	}
	if diagnosis.Exact.KeptCount != 3 {
		t.Fatalf("KeptCount = %d, want all 3 offers past every filter", diagnosis.Exact.KeptCount)
	}
}

func TestVastReportedNineteenGiBRejectedByVRAM(t *testing.T) {
	client, _ := stubVastSearch(t, vastH100NVLSearchJSON(`"gpu_ram": 19456, `))

	exact := DiagnosePlacement([]cloud.Client{client}, h100NVLGroup(26813, nil), nil,
		PlacementDiagnosisOptions{MinReliability: 0.85}).Exact
	if exact.Offer != nil {
		t.Fatalf("19 GiB offer admitted under a 20 GiB floor: %+v", exact.Offer)
	}
}

// Absent and zero gpu_ram are unknown capacity. The H100 NVL catalog entry
// names 94 GB, but unknown capacity is never replaced by that nominal value: a
// hard floor fails closed.
func TestVastUnreportedCapacityFailsClosedWithoutNominalFill(t *testing.T) {
	for _, tc := range []struct{ name, field string }{
		{"absent", ""},
		{"zero", `"gpu_ram": 0, `},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := stubVastSearch(t, vastH100NVLSearchJSON(tc.field))
			offers, err := client.SearchOffers(cloud.OfferConstraints{GPUClass: "H100-NVL", MinGPUMemGB: 20})
			if err != nil || len(offers) != 3 {
				t.Fatalf("SearchOffers = (%d offers, %v), want 3 parsed offers", len(offers), err)
			}
			for _, offer := range offers {
				if offer.GPUMemGB != 0 {
					t.Fatalf("GPUMemGB = %v for unreported gpu_ram, want 0 (unknown)", offer.GPUMemGB)
				}
			}

			exact := DiagnosePlacement([]cloud.Client{client}, h100NVLGroup(26814, nil), nil,
				PlacementDiagnosisOptions{MinReliability: 0.85}).Exact
			if exact.Offer != nil {
				t.Fatalf("offer with unknown capacity admitted under a 20 GiB floor: %+v", exact.Offer)
			}
		})
	}
}
