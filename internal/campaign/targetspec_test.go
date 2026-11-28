package campaign

import (
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placement"
)

func TestTargetSpecFromOfferPreservesCloudGPUClassCompatibility(t *testing.T) {
	tests := []struct {
		name      string
		requested string
		gpuName   string
	}{
		{name: "a100 sxm variant", requested: "a100", gpuName: "A100 SXM4"},
		{name: "rtx4090 punctuation", requested: "rtx4090", gpuName: "RTX_4090"},
		{name: "bare numeric alias", requested: "3090", gpuName: "RTX 3090"},
		{name: "broad nvidia", requested: "nvidia", gpuName: "RTX 4090"},
		{name: "ampere minimum generation", requested: "ampere+", gpuName: "RTX A6000"},
		{name: "v100 tesla alias", requested: "v100", gpuName: "Tesla V100"},
		{name: "a6000 rtx alias", requested: "a6000", gpuName: "RTX A6000"},
		{name: "gh200 grace hopper alias", requested: "gh200", gpuName: "Grace Hopper"},
		{name: "rtx4080 admits super variant", requested: "rtx-4080", gpuName: "RTX 4080S"},
		{name: "rtx4080 super admits short provider spelling", requested: "rtx-4080-super", gpuName: "RTX 4080S"},
		{name: "rtx4080 super admits long provider spelling", requested: "rtx-4080-super", gpuName: "RTX 4080 SUPER"},
		{name: "h100 broad admits pcie variant", requested: "h100", gpuName: "H100 PCIE"},
		{name: "h100 broad admits sxm variant", requested: "h100", gpuName: "H100 SXM"},
		{name: "h100 pcie pins pcie variant", requested: "h100-pcie", gpuName: "H100 PCIE"},
		{name: "h100 sxm pins sxm variant", requested: "h100-sxm", gpuName: "H100 SXM"},
		{name: "h100 hbm3 aliases sxm variant", requested: "h100-hbm3", gpuName: "H100 SXM"},
		{name: "unknown vastai still satisfies broad nvidia", requested: "nvidia", gpuName: "Future Accelerator Z9"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := TargetSpecFromOffer(cloud.Offer{
				Provider:   cloud.ProviderVastai,
				ProviderID: tt.name,
				GPUName:    tt.gpuName,
				GPUMemGB:   24,
				NumGPUs:    1,
			})
			got := placement.EvaluateEligibility(placement.Constraints{GPUClass: tt.requested}, target).Eligible
			if !got {
				t.Fatalf("EvaluateEligibility rejected %q vs %q", tt.requested, tt.gpuName)
			}
		})
	}
}

func TestTargetSpecFromOfferRejectsMismatchedH100Variant(t *testing.T) {
	tests := []struct {
		name      string
		requested string
		gpuName   string
	}{
		{name: "pcie excludes sxm", requested: "h100-pcie", gpuName: "H100 SXM"},
		{name: "sxm excludes pcie", requested: "h100-sxm", gpuName: "H100 PCIE"},
		{name: "hbm3 excludes pcie", requested: "h100-hbm3", gpuName: "H100 PCIE"},
		{name: "nvl excludes sxm", requested: "h100-nvl", gpuName: "H100 SXM"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := TargetSpecFromOffer(cloud.Offer{
				Provider:   cloud.ProviderVastai,
				ProviderID: tt.name,
				GPUName:    tt.gpuName,
				GPUMemGB:   80,
				NumGPUs:    1,
			})
			if got := placement.EvaluateEligibility(placement.Constraints{GPUClass: tt.requested}, target); got.Eligible {
				t.Fatalf("EvaluateEligibility accepted %q vs %q", tt.requested, tt.gpuName)
			}
		})
	}
}

func TestTargetSpecFromCloudInstancePreservesCloudGPUClassCompatibility(t *testing.T) {
	inst := db.Launch{
		Provider:           string(cloud.ProviderVastai),
		ProviderInstanceID: "vastai:123",
		GPUClass:           "A100",
		ResolvedGPUName:    "A100 SXM4",
		GPUMemGB:           80,
		NumGPUs:            2,
	}
	target := TargetSpecFromCloudInstance(inst)
	c := placement.Constraints{GPUClass: "a100", GPUMemGB: 80, NumGPUs: 2}
	if got := placement.EvaluateEligibility(c, target); !got.Eligible {
		t.Fatalf("EvaluateEligibility = ineligible (%v), want instance accepted", got.Messages())
	}
}

func TestTargetSpecFromCloudInstanceInterconnectSignalsUnknownDoesNotReject(t *testing.T) {
	inst := db.Launch{
		Provider:           string(cloud.ProviderVastai),
		ProviderInstanceID: "vastai:123",
		GPUClass:           "A100",
		GPUMemGB:           80,
		NumGPUs:            1,
	}
	target := TargetSpecFromCloudInstance(inst)
	c := placement.Constraints{GPUClass: "nvidia", GPUMemGB: 80, Interconnect: "nvlink"}
	if got := placement.EvaluateEligibility(c, target); !got.Eligible {
		t.Fatalf("EvaluateEligibility = ineligible (%v), want unknown cloud interconnect signals accepted", got.Messages())
	}
}

func TestCloudNormalizationDocumentsRTX4080Fork(t *testing.T) {
	requested := "rtx4080"
	gpuName := "RTX 4080S"
	host := inventory.HostSpec{
		Name: "host-4080s",
		GPUs: []inventory.GPUSpec{{
			Name:   gpuName,
			Class:  "rtx4080s",
			Memory: "16GB",
		}},
	}
	if verdict := placement.CheckHostConstraints(host, placement.Constraints{GPUClass: requested}); verdict.Eligible {
		t.Fatal("test precondition failed: on-prem structured matcher should reject exact RTX 4080 against RTX 4080S")
	}
	// Reconciliation: Phase 1 keeps structured matching as the predicate, but
	// cloud target normalization absorbs the provider alias so cloud behavior
	// does not regress when callers migrate in Phase 2.
	target := TargetSpecFromOffer(cloud.Offer{
		Provider:   cloud.ProviderVastai,
		ProviderID: "4080s",
		GPUName:    gpuName,
		GPUMemGB:   16,
		NumGPUs:    1,
	})
	if got := placement.EvaluateEligibility(placement.Constraints{GPUClass: requested}, target); !got.Eligible {
		t.Fatalf("EvaluateEligibility = ineligible (%v), want cloud alias accepted", got.Messages())
	}
}

func TestCloudGenerationConstraintUsesStructuredMatcher(t *testing.T) {
	target := TargetSpecFromOffer(cloud.Offer{
		Provider:   cloud.ProviderVastai,
		ProviderID: "4090",
		GPUName:    "RTX 4090",
		GPUMemGB:   24,
		NumGPUs:    1,
	})
	if got := placement.EvaluateEligibility(placement.Constraints{GPUClass: "ampere+"}, target); !got.Eligible {
		t.Fatalf("ampere+ should accept Ada offer after normalization: %v", got.Messages())
	}
	if got := placement.EvaluateEligibility(placement.Constraints{GPUClass: "hopper"}, target); got.Eligible {
		t.Fatal("hopper exact generation should reject Ada offer")
	}
}

func TestCloudTargetAliasesRemainOwnedByEachTarget(t *testing.T) {
	offer := cloud.Offer{
		Provider: cloud.ProviderVastai, ProviderID: "alias-ownership",
		GPUName: "RTX 3090", GPUMemGB: 24, NumGPUs: 1,
	}
	first := TargetSpecFromOffer(offer)
	first.Devices[0].AddClassAlias("a100")
	request := placement.Constraints{GPUClass: "a100"}
	if !placement.EvaluateEligibility(request, first).Eligible {
		t.Fatal("explicitly adding an alias must affect its own target")
	}

	second := TargetSpecFromOffer(offer)
	if placement.EvaluateEligibility(request, second).Eligible {
		t.Fatal("an alias added to one target changed another target's GPU eligibility")
	}
	if !placement.EvaluateEligibility(placement.Constraints{GPUClass: "3090"}, second).Eligible {
		t.Fatal("the independent target lost its catalogue aliases")
	}
}

func TestCloudTargetAliasCachePreservesProviderSpellingSemantics(t *testing.T) {
	offer := cloud.Offer{
		Provider: cloud.ProviderVastai, ProviderID: "provider-spelling",
		GPUName: "RTX 4080S", GPUMemGB: 16, NumGPUs: 1,
	}
	request := placement.Constraints{GPUClass: "rtx4080"}
	if !placement.EvaluateEligibility(request, TargetSpecFromOffer(offer)).Eligible {
		t.Fatal("the canonical provider spelling must retain its broad class alias")
	}

	offer.GPUName = "RTX_4080S"
	if placement.EvaluateEligibility(request, TargetSpecFromOffer(offer)).Eligible {
		t.Fatal("normalizing a cache key widened the provider's broad class match")
	}
}

// Family eligibility on offers follows one convention: the NVIDIA-only
// marketplace contracts (vastai, runpod — the family search sends no gpu_name
// filter) cover unknown names, and every other source gets the shared
// positive/unknown recognition. No empty-family fallback may read an
// unbranded device as NVIDIA.
func TestTargetSpecFromOfferFamilyFollowsSharedRecognition(t *testing.T) {
	tests := []struct {
		name     string
		provider cloud.Provider
		gpuName  string
		wantOK   bool
	}{
		{name: "vastai marketplace contract covers unknown names", provider: cloud.ProviderVastai, gpuName: "Future Accelerator Z9", wantOK: true},
		{name: "runpod marketplace contract covers unknown names", provider: cloud.ProviderRunpod, gpuName: "Future Accelerator Z9", wantOK: true},
		{name: "uncatalogued branding satisfies broad nvidia", provider: cloud.ProviderVastai, gpuName: "Quadro RTX 8000", wantOK: true},
		{name: "branding satisfies broad nvidia without marketplace forcing", provider: cloud.Provider("othermarket"), gpuName: "Quadro RTX 8000", wantOK: true},
		{name: "unbranded unknown on another provider stays unknown", provider: cloud.Provider("othermarket"), gpuName: "Future Accelerator Z9", wantOK: false},
		{name: "unbranded unknown without provider stays unknown", provider: "", gpuName: "Future Accelerator Z9", wantOK: false},
		{name: "apple silicon on another provider is not nvidia", provider: cloud.Provider("othermarket"), gpuName: "M2 Max", wantOK: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := TargetSpecFromOffer(cloud.Offer{
				Provider:   tt.provider,
				ProviderID: tt.name,
				GPUName:    tt.gpuName,
				GPUMemGB:   24,
				NumGPUs:    1,
			})
			got := placement.EvaluateEligibility(placement.Constraints{GPUClass: "nvidia"}, target).Eligible
			if got != tt.wantOK {
				t.Fatalf("broad nvidia eligible=%v, want %v", got, tt.wantOK)
			}
		})
	}
}

// An uncatalogued positively branded offer (wj16121: "Q RTX8000" delivered as
// a Quadro RTX 8000) is broad-nvidia eligible but establishes no generation:
// generation requests keep failing closed instead of inferring Turing from
// the brand.
func TestTargetSpecFromOfferUncataloguedBrandingKeepsGenerationFailClosed(t *testing.T) {
	target := TargetSpecFromOffer(cloud.Offer{
		Provider:   cloud.ProviderVastai,
		ProviderID: "quadro-generation",
		GPUName:    "Quadro RTX 8000",
		GPUMemGB:   48,
		NumGPUs:    1,
	})
	for _, class := range []string{"turing", "turing+", "ampere", "ampere+"} {
		if got := placement.EvaluateEligibility(placement.Constraints{GPUClass: class}, target).Eligible; got {
			t.Errorf("%q admitted an uncatalogued branded offer with no generation evidence", class)
		}
	}
	if got := placement.EvaluateEligibility(placement.Constraints{GPUClass: "nvidia"}, target); !got.Eligible {
		t.Fatalf("broad nvidia rejected the uncatalogued branded offer: %v", got.Messages())
	}
}
