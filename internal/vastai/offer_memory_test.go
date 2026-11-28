package vastai

import (
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/cloud"
)

// gpu_ram is total per-GPU capacity in MiB. The client converts it to GiB and
// the cloud adapter carries that value unchanged; an absent or zero value
// stays zero (unknown) rather than being filled from the GPU name's catalogued
// capacity. Vast reports no free-memory field, so none is synthesized.
func TestSearchOffersConvertsReportedGPURAMMiBToTotalGiB(t *testing.T) {
	t.Parallel()
	stub := filepath.Join(t.TempDir(), "vastai")
	writeExecutableStub(t, stub, `#!/bin/sh
cat <<'JSON'
[
  {"id": 1, "gpu_name": "H100 NVL", "num_gpus": 1, "gpu_ram": 96256, "dph_total": 2.10, "reliability2": 0.99},
  {"id": 2, "gpu_name": "RTX 4000", "num_gpus": 1, "gpu_ram": 19456, "dph_total": 0.20, "reliability2": 0.99},
  {"id": 3, "gpu_name": "H100 NVL", "num_gpus": 1, "dph_total": 2.10, "reliability2": 0.99},
  {"id": 4, "gpu_name": "H100 NVL", "num_gpus": 1, "gpu_ram": 0, "dph_total": 2.10, "reliability2": 0.99}
]
JSON
`)

	offers, err := NewCloudClient(&Client{CLIPath: stub}).SearchOffers(cloud.OfferConstraints{})
	if err != nil {
		t.Fatalf("SearchOffers: %v", err)
	}
	want := map[string]float64{"1": 94, "2": 19, "3": 0, "4": 0}
	if len(offers) != len(want) {
		t.Fatalf("offers = %+v, want %d", offers, len(want))
	}
	for _, offer := range offers {
		if got := offer.GPUMemGB; got != want[offer.ProviderID] {
			t.Errorf("offer %s GPUMemGB = %v, want %v", offer.ProviderID, got, want[offer.ProviderID])
		}
	}
}
