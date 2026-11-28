package campaign

import (
	"testing"

	"github.com/osteele/weft/internal/bidding"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// Target authorization precedes memory checks. Planner diagnoses and incident
// fingerprints must retain the stage that rejected the offers.

// h100NVLOffer reports 96256 MiB per GPU — the Vast gpu_ram value an H100 NVL
// carries — as a cloud offer. 96256 / 1024 = 94 GiB total capacity.
func h100NVLOffer(id string) cloud.Offer {
	return cloud.Offer{
		ProviderID: id, Provider: cloud.ProviderVastai,
		GPUName: "H100 NVL", NumGPUs: 1, GPUMemGB: 96256.0 / 1024.0,
		CostPerHour: 2.00, Reliability: 0.99, CUDAVersion: 12.8,
		DriverVersion: "570.124.06", MachineID: "m-" + id,
	}
}

func authorizedOnlyElsewhereGroup(jobID int64) InstanceGroup {
	return InstanceGroup{
		GPUClass: "H100-NVL", GPUMemGB: 20, NumGPUs: 1,
		Jobs: []*db.Job{{ID: jobID, GPUClass: "H100-NVL", EdgeAuthorizedTargets: []string{"host-alpha"}}},
	}
}

func rankThroughChain(group InstanceGroup, offers []cloud.Offer) GroupOffer {
	return rankOfferWithProfile(group, offers, nil, 1, bidding.ConstantSetup(0), bidding.StrategyCheap.Profile(), 0)
}

func TestAuthorizedTargetRejectionIsNotReportedAsVRAM(t *testing.T) {
	offers := []cloud.Offer{h100NVLOffer("1"), h100NVLOffer("2"), h100NVLOffer("3")}
	group := authorizedOnlyElsewhereGroup(26801)

	result := rankThroughChain(group, offers)
	if result.Offer != nil {
		t.Fatalf("offer %+v admitted outside the jobs' authorized targets", result.Offer)
	}
	st := result.FilterStats
	if st.RawCount != 3 || st.AfterPlatform != 3 || st.AuthorizedTargetFiltered != 3 || st.AfterAuthorizedTarget != 0 {
		t.Fatalf("stats = %+v, want 3 raw, 3 past platform, 3 removed by authorized targets", st)
	}
	// Downstream stages never ran: their counters must stay zero rather than
	// fabricate a memory verdict for offers no memory check evaluated.
	if st.VRAMFiltered != 0 || st.SKUMemoryFiltered != 0 || st.BestRejectedVRAMGB != 0 || st.VRAMRequestedGB != 0 {
		t.Fatalf("stats = %+v, want no memory-stage evidence", st)
	}

	if got := filterStageCode(st); got != FilterStageAuthorizedTarget {
		t.Fatalf("filterStageCode = %q, want %q", got, FilterStageAuthorizedTarget)
	}
	if got := filterStatsFingerprint(st); got != "vastai/search-offers/empty-result:authorized-target" {
		t.Fatalf("fingerprint = %q, want authorized-target class", got)
	}

	// Planner consumer: the persisted reason, diagnosis stage, and coalescing
	// key all come from the same stats.
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	applyGroupOffer(&plan, group, result, nil, 0.85)
	if got := plan.BlockedReasonFingerprints[26801]; got != "vastai/search-offers/empty-result:authorized-target" {
		t.Fatalf("blocked fingerprint = %q, want authorized-target class", got)
	}
	if diag := plan.BlockedDiagnoses[26801]; diag == nil || diag.FilterStage != FilterStageAuthorizedTarget || diag.OffersFound != 3 {
		t.Fatalf("diagnosis = %+v, want authorized_target stage over 3 offers", diag)
	}
}

// The same offers with no target grant pass every memory stage: 94 GiB total
// satisfies a 20 GiB floor. This pins that the rejection above came from
// authorization alone, without relaxing it.
func TestH100NVLTotalCapacityPassesTwentyGiBFloorWithoutGrant(t *testing.T) {
	group := authorizedOnlyElsewhereGroup(26802)
	group.Jobs[0].EdgeAuthorizedTargets = nil

	result := rankThroughChain(group, []cloud.Offer{h100NVLOffer("1")})
	if result.Offer == nil {
		t.Fatalf("no offer admitted; stats = %+v detail = %q", result.FilterStats, result.FilterStats.NoOffersDetail(""))
	}
	st := result.FilterStats
	if st.AuthorizedTargetFiltered != 0 || st.AfterAuthorizedTarget != 1 || st.VRAMFiltered != 0 || st.AfterVRAM != 1 {
		t.Fatalf("stats = %+v, want the offer to pass authorization and VRAM", st)
	}
}

func TestExplicitInsufficientVRAMStillReportsVRAM(t *testing.T) {
	small := h100NVLOffer("small")
	small.GPUName = "RTX 4000"
	small.GPUMemGB = 19
	group := InstanceGroup{GPUMemGB: 20, NumGPUs: 1, Jobs: []*db.Job{{ID: 26803}}}

	st := rankThroughChain(group, []cloud.Offer{small}).FilterStats
	if st.AuthorizedTargetFiltered != 0 || st.AfterAuthorizedTarget != 1 {
		t.Fatalf("stats = %+v, want the unconstrained authorization stage to pass the offer", st)
	}
	if st.VRAMFiltered != 1 || st.AfterVRAM != 0 || st.BestRejectedVRAMGB != 19 || st.VRAMRequestedGB != 20 {
		t.Fatalf("stats = %+v, want a recorded VRAM rejection of the 19 GiB offer", st)
	}
	if got := filterStageCode(st); got != FilterStageVRAM {
		t.Fatalf("filterStageCode = %q, want %q", got, FilterStageVRAM)
	}
	if got := filterStatsFingerprint(st); got != "vastai/search-offers/empty-result:vram" {
		t.Fatalf("fingerprint = %q, want vram class", got)
	}
}

// Unknown reported capacity stays unknown: no SKU nominal fill-in, and a hard
// floor fails closed at the VRAM stage, never later.
func TestUnknownReportedCapacityFailsClosedUnderMemoryFloor(t *testing.T) {
	unknown := h100NVLOffer("unknown")
	unknown.GPUMemGB = 0
	group := InstanceGroup{GPUClass: "H100-NVL", GPUMemGB: 20, NumGPUs: 1, Jobs: []*db.Job{{ID: 26804}}}

	result := rankThroughChain(group, []cloud.Offer{unknown})
	if result.Offer != nil {
		t.Fatalf("offer with unreported capacity admitted under a 20 GiB floor: %+v", result.Offer)
	}
	st := result.FilterStats
	if st.VRAMFiltered != 1 || st.VRAMUnknownFiltered != 1 || st.AfterVRAM != 0 {
		t.Fatalf("stats = %+v, want fail-closed VRAM rejection recorded as unknown capacity", st)
	}
	if got := filterStageCode(st); got != FilterStageVRAM {
		t.Fatalf("filterStageCode = %q, want %q", got, FilterStageVRAM)
	}
	// BestRejectedVRAMGB records only positive observations; an unreported
	// capacity must not appear as a measured near miss.
	if st.BestRejectedVRAMGB != 0 {
		t.Fatalf("BestRejectedVRAMGB = %v, want 0 for unreported capacity", st.BestRejectedVRAMGB)
	}
	if spec := TargetSpecFromOffer(unknown); len(spec.Devices) != 1 || spec.Devices[0].MemoryGB != 0 || spec.Devices[0].MemoryMiB != 0 {
		t.Fatalf("target devices = %+v, want unknown memory left at zero (no nominal-capacity inference)", spec.Devices)
	}
}

// A measured shortfall and an unreported capacity are both VRAM rejections,
// but only the measured one is a near miss.
func TestMixedMeasuredAndUnknownVRAMRejectionsStaySeparate(t *testing.T) {
	small := h100NVLOffer("small")
	small.GPUName = "RTX 4000"
	small.GPUMemGB = 19
	unknown := h100NVLOffer("unknown")
	unknown.GPUMemGB = 0
	group := InstanceGroup{GPUMemGB: 20, NumGPUs: 1, Jobs: []*db.Job{{ID: 26807}}}

	st := rankThroughChain(group, []cloud.Offer{small, unknown}).FilterStats
	if st.VRAMFiltered != 2 || st.VRAMUnknownFiltered != 1 || st.BestRejectedVRAMGB != 19 {
		t.Fatalf("stats = %+v, want 2 VRAM rejections, 1 unknown, best measured 19 GiB", st)
	}
}

func TestPlatformRejectionKeepsAttributionAcrossConsumers(t *testing.T) {
	group := InstanceGroup{
		GPUMemGB: 20, NumGPUs: 1,
		Jobs: []*db.Job{{ID: 26805, CLIResourceOverrides: &db.CLIResourceOverrides{Platform: "darwin/arm64"}}},
	}
	st := rankThroughChain(group, []cloud.Offer{h100NVLOffer("1"), h100NVLOffer("2")}).FilterStats
	if st.PlatformFiltered != 2 || st.AfterPlatform != 0 || st.AuthorizedTargetFiltered != 0 || st.VRAMFiltered != 0 {
		t.Fatalf("stats = %+v, want platform-only rejection", st)
	}
	if got := filterStageCode(st); got != FilterStagePlatform {
		t.Fatalf("filterStageCode = %q, want %q", got, FilterStagePlatform)
	}
	if got := filterStatsFingerprint(st); got != "vastai/search-offers/empty-result:platform" {
		t.Fatalf("fingerprint = %q, want platform class (not the VRAM sentinel)", got)
	}
}

// Platform and authorization can each reject a different part of the market.
func TestPartialPlatformThenAuthorizedTargetNamesBothStages(t *testing.T) {
	linux := h100NVLOffer("1")
	unknownPlatform := h100NVLOffer("2")
	unknownPlatform.Provider = cloud.Provider("unknown-provider")
	group := InstanceGroup{
		GPUMemGB: 20, NumGPUs: 1,
		Jobs: []*db.Job{{
			ID:                    26806,
			EdgeAuthorizedTargets: []string{"host-alpha"},
			CLIResourceOverrides:  &db.CLIResourceOverrides{Platform: "linux/amd64"},
		}},
	}
	st := rankThroughChain(group, []cloud.Offer{linux, unknownPlatform}).FilterStats
	if st.PlatformFiltered != 1 || st.AfterPlatform != 1 || st.AuthorizedTargetFiltered != 1 || st.AfterAuthorizedTarget != 0 {
		t.Fatalf("stats = %+v, want one platform and one authorization rejection", st)
	}
	if got := filterStageCode(st); got != FilterStageAuthorizedTarget {
		t.Fatalf("filterStageCode = %q, want the stage that emptied the set", got)
	}
}

// A stage that was never reached is not a rejecting stage: a zero After*
// counter without its removed counter is not evidence.
func TestFilterStageCodeAuthorizedTargetRequiresEvidence(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stats OfferFilterStats
		want  string
	}{
		{"authorized target emptied", OfferFilterStats{RawCount: 4, AfterPlatform: 4, AuthorizedTargetFiltered: 4}, FilterStageAuthorizedTarget},
		{"authorized target unreached after platform", OfferFilterStats{RawCount: 4, PlatformFiltered: 4}, FilterStagePlatform},
		{"authorized target partial", OfferFilterStats{RawCount: 4, AfterPlatform: 4, AuthorizedTargetFiltered: 1, AfterAuthorizedTarget: 3, AfterSKUMemory: 3, VRAMFiltered: 3}, FilterStageVRAM},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := filterStageCode(tc.stats); got != tc.want {
				t.Fatalf("filterStageCode = %q, want %q", got, tc.want)
			}
		})
	}
}
