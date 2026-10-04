package campaign

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestApplyGroupOffer_LaunchableSkipsOnlyReusedJobs(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{
		Jobs: []*db.Job{
			{ID: 706},
			{ID: 707},
		},
	}
	offer := GroupOffer{Offer: &cloud.Offer{}}
	reused := map[int64]struct{}{706: {}}

	applyGroupOffer(&plan, group, offer, reused, 0.95)

	if len(plan.BlockedReasons) != 0 {
		t.Fatalf("blocked reasons = %v, want none", plan.BlockedReasons)
	}
}

func TestApplyGroupOffer_OfferFetchTimeoutIsUnknownNotNoOffers(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{Jobs: []*db.Job{{ID: 909}}}
	offer := GroupOffer{Err: fmt.Errorf("%w: %w", ErrOfferSnapshotUnavailable, cloud.ErrProviderCommandTimeout)}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	reason := plan.BlockedReasons[909]
	if !strings.Contains(reason, ErrOfferSnapshotUnavailable.Error()) {
		t.Fatalf("blocked reason = %q, want offer fetch unavailable", reason)
	}
	if !strings.Contains(reason, "market unknown") || !strings.Contains(reason, "Weft will retry") {
		t.Fatalf("blocked reason = %q, want retrying unknown-market detail", reason)
	}
	if !strings.Contains(reason, cloud.ErrProviderCommandTimeout.Error()) {
		t.Fatalf("blocked reason = %q, want timeout detail", reason)
	}
	if strings.Contains(reason, "no offers") {
		t.Fatalf("blocked reason = %q, must not collapse timeout to no offers", reason)
	}
	detail := plan.BlockedReasonDetails[909]
	if !strings.Contains(detail, cloud.ErrProviderCommandTimeout.Error()) {
		t.Fatalf("BlockedReasonDetails[909] = %q, want timeout detail", detail)
	}
	if strings.Contains(detail, "market unknown") {
		t.Fatalf("BlockedReasonDetails[909] = %q, want underlying cause without display suffix", detail)
	}
	diag := plan.BlockedDiagnoses[909]
	if diag == nil {
		t.Fatal("BlockedDiagnoses[909] missing, want a planner diagnosis carrier")
	}
	if diag.Category != PlannerBlockOfferFetchUnavailable {
		t.Fatalf("diagnosis category = %v, want PlannerBlockOfferFetchUnavailable", diag.Category)
	}
	if diag.SearchCompleted {
		t.Fatal("diagnosis marks the search completed; a failed fetch must not report an offer count")
	}
}

func TestSanitizeBlockedReasonClarifiesBareOfferFetchUnavailable(t *testing.T) {
	got := SanitizeBlockedReason(ErrOfferSnapshotUnavailable.Error())
	for _, want := range []string{"provider offer fetch unavailable", "market unknown", "Weft will retry"} {
		if !strings.Contains(got, want) {
			t.Fatalf("SanitizeBlockedReason() = %q, want %q", got, want)
		}
	}
}

func TestSanitizeBlockedReasonUpdatesStoredSurvivalWording(t *testing.T) {
	got := SanitizeBlockedReason("1 offer rejected (predicted survival 27% < required 40%)")
	if want := "1 offer rejected (predicted survival 27% < 40%)"; got != want {
		t.Fatalf("SanitizeBlockedReason() = %q, want %q", got, want)
	}
}

func TestApplyGroupOffer_BlocksOnlyUnreusedJobsWhenNoOffer(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{
		Jobs: []*db.Job{
			{ID: 706},
			{ID: 707},
		},
	}
	offer := GroupOffer{Err: errors.New("capacity unavailable")}
	reused := map[int64]struct{}{706: {}}

	applyGroupOffer(&plan, group, offer, reused, 0.95)

	if got := plan.BlockedReasons[707]; got != "planner: capacity unavailable" {
		t.Fatalf("blocked reason for 707 = %q, want %q", got, "planner: capacity unavailable")
	}
	if _, exists := plan.BlockedReasons[706]; exists {
		t.Fatalf("unexpected blocked reason for reused job 706: %q", plan.BlockedReasons[706])
	}
}

// TestApplyGroupOffer_FullDetailPreservedForMultiLineError verifies that when
// the offer carries a multi-line error (e.g. wrapped vastai CLI stderr), the
// sanitized compact form lands in BlockedReasons while the full text lands in
// BlockedReasonDetails — the TUI disclosure relies on the latter to show the
// underlying provider message instead of a clipped one-liner.
func TestApplyGroupOffer_FullDetailPreservedForMultiLineError(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{Jobs: []*db.Job{{ID: 808}}}
	full := "search offers: provider rejected request: Warning: ignoring legacy parameter\n" +
		"{\"error\": true, \"status_code\": 400, \"msg\": \"bogus_field is not a valid search key\"}"
	offer := GroupOffer{Err: errors.New(full)}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	compact, ok := plan.BlockedReasons[808]
	if !ok || compact == "" {
		t.Fatalf("BlockedReasons[808] missing, want compact reason")
	}
	detail, ok := plan.BlockedReasonDetails[808]
	if !ok || detail == "" {
		t.Fatalf("BlockedReasonDetails[808] missing, want full multi-line detail")
	}
	if !strings.Contains(detail, "bogus_field is not a valid search key") {
		t.Fatalf("detail = %q, want full stderr line preserved", detail)
	}
	if strings.Contains(compact, "\n") {
		t.Fatalf("compact reason = %q, must be single-line for TUI display", compact)
	}
}

func TestSanitizeBlockedReason_CollapsesSuccessFalseProviderRejected(t *testing.T) {
	raw := "provider returned success=false: provider rejected request (vastai create-instance) (contract 42398814)"

	got := SanitizeBlockedReason(raw)
	want := "provider rejected request (vastai create-instance) (contract 42398814); Weft will retry with fresh offers"

	if got != want {
		t.Fatalf("SanitizeBlockedReason() = %q, want %q", got, want)
	}
}

func TestSanitizeBlockedReason_RewritesProviderRefreshInstruction(t *testing.T) {
	raw := "offer unavailable: pod create --gpu-id: There are no longer any instances available with the requested specifications. Please refresh and try again."

	got := SanitizeBlockedReason(raw)
	want := "offer unavailable: pod create --gpu-id: requested instance type is no longer available; Weft will retry with fresh offers"

	if got != want {
		t.Fatalf("SanitizeBlockedReason() = %q, want %q", got, want)
	}
	if strings.Contains(got, "refresh") {
		t.Fatalf("SanitizeBlockedReason() = %q, should not expose provider refresh instruction", got)
	}
	if strings.HasSuffix(got, ".") || strings.HasSuffix(got, ";") {
		t.Fatalf("SanitizeBlockedReason() = %q, should not end with join punctuation", got)
	}
}

// TestApplyGroupOffer_FingerprintFromProviderError verifies that when
// offer.Err is a *cloud.ProviderError, applyGroupOffer extracts the
// fingerprint into plan.BlockedReasonFingerprints. This is the substrate that
// lets the TUI coalesce 18 jobs sharing one upstream cause (e.g. the vastai
// driver_vers 400) into a single incident instead of N look-alike buckets.
func TestApplyGroupOffer_FingerprintFromProviderError(t *testing.T) {
	pe := cloud.WrapProviderError(
		cloud.ErrProviderRejected,
		"vastai",
		"search-offers",
		400,
		"ask_contract_offers.driver_vers gte None: query values can't be None",
		"vastai", "search-offers", "400/bad-field:driver_vers",
	)
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{Jobs: []*db.Job{{ID: 808}}}
	offer := GroupOffer{Err: pe}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	want := "vastai/search-offers/400/bad-field:driver_vers"
	if got := plan.BlockedReasonFingerprints[808]; got != want {
		t.Fatalf("BlockedReasonFingerprints[808] = %q, want %q", got, want)
	}
}

// TestApplyGroupOffer_FingerprintFromFilterStats verifies that empty-after-
// filter cases also produce a categorical fingerprint so VRAM/CUDA/arch
// shortfalls coalesce across groups even when no upstream error reached the
// planner.
func TestApplyGroupOffer_FingerprintFromFilterStats(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{GPUClass: "ampere+", GPUMemGB: 40, Jobs: []*db.Job{{ID: 911}}}
	offer := GroupOffer{FilterStats: OfferFilterStats{RawCount: 12, AfterVRAM: 0}}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	if got := plan.BlockedReasonFingerprints[911]; got != "vastai/search-offers/empty-result:vram" {
		t.Fatalf("BlockedReasonFingerprints[911] = %q, want vram class", got)
	}
}

func TestApplyGroupOffer_FingerprintFromForwardCompatFilterStats(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{GPUClass: "RTX 3090", Jobs: []*db.Job{{ID: 913}}}
	offer := GroupOffer{
		FilterStats: OfferFilterStats{
			RawCount:              3,
			AfterVRAM:             3,
			AfterCUDA:             3,
			AfterProvider:         3,
			ForwardCompatFiltered: 3,
			AfterForward:          0,
		},
	}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	if got := plan.BlockedReasonFingerprints[913]; got != "vastai/search-offers/empty-result:forward-compat-driver" {
		t.Fatalf("BlockedReasonFingerprints[913] = %q, want forward-compat class", got)
	}
}

func TestApplyGroupOffer_FingerprintFromImagePrestartFailure(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{Jobs: []*db.Job{{ID: 914}}}
	offer := GroupOffer{Err: &ImagePrestartFailureError{Image: "lmsysorg/sglang:v0.5.10.post1", Count: 3, LaunchIDs: []int64{42}}}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	if got := plan.BlockedReasonFingerprints[914]; got != "image/prestart-failure:lmsysorg/sglang:v0.5.10.post1" {
		t.Fatalf("BlockedReasonFingerprints[914] = %q, want image pre-start fingerprint", got)
	}
	if !strings.Contains(plan.BlockedReasons[914], "blocking fresh launches") {
		t.Fatalf("BlockedReasons[914] = %q, want image block explanation", plan.BlockedReasons[914])
	}
}

// TestApplyGroupOffer_NoFingerprintForPlainError verifies the no-fingerprint
// fallback so today's per-message bucketing continues for unclassified errors.
func TestApplyGroupOffer_NoFingerprintForPlainError(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{Jobs: []*db.Job{{ID: 912}}}
	offer := GroupOffer{Err: errors.New("some upstream complaint we don't classify")}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	if _, ok := plan.BlockedReasonFingerprints[912]; ok {
		t.Fatalf("BlockedReasonFingerprints[912] set unexpectedly")
	}
	if plan.BlockedReasons[912] == "" {
		t.Fatal("BlockedReasons[912] empty, want compact reason")
	}
}

// TestApplyGroupOffer_DetailOmittedWhenCompactSufficient verifies that single
// short reasons (the common case) do not bloat BlockedReasonDetails — there's
// no point persisting a duplicate of the compact line.
func TestApplyGroupOffer_DetailOmittedWhenCompactSufficient(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{
		GPUClass: "ampere+",
		GPUMemGB: 40,
		Jobs:     []*db.Job{{ID: 909}},
	}
	offer := GroupOffer{FilterStats: OfferFilterStats{RawCount: 0}}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	if _, ok := plan.BlockedReasonDetails[909]; ok {
		t.Fatalf("BlockedReasonDetails[909] set unexpectedly, want no entry for short single-line reason")
	}
	if plan.BlockedReasons[909] == "" {
		t.Fatalf("BlockedReasons[909] empty, want compact reason")
	}
}

func TestApplyGroupOffer_NoOfferEmitsConstraintAwareReason(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{
		GPUClass: "ampere+",
		GPUMemGB: 40,
		Jobs:     []*db.Job{{ID: 910}},
	}
	offer := GroupOffer{
		FilterStats: OfferFilterStats{RawCount: 12, AfterVRAM: 0},
	}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	got := plan.BlockedReasons[910]
	if got == "planner: no compatible offers" {
		t.Fatalf("blocked reason regressed to generic message: %q", got)
	}
	if !strings.Contains(got, "12 offers found") || !strings.Contains(got, "VRAM") {
		t.Fatalf("blocked reason = %q, want a constraint-aware message mentioning offer count and VRAM", got)
	}
}

func TestBuildLaunchGroups_SkipsReusedJobsAndCostsPerGroup(t *testing.T) {
	candidate := &CandidateResult{
		Groups: []InstanceGroup{
			{Jobs: []*db.Job{{ID: 101}, {ID: 102}}},
			{Jobs: []*db.Job{{ID: 103}}},
		},
		Offers: []GroupOffer{
			{Offer: &cloud.Offer{CostPerHour: 0.99}},
			{Offer: &cloud.Offer{CostPerHour: 0.50}},
		},
	}
	reused := map[int64]struct{}{101: {}}

	groups := buildLaunchGroups(candidate, reused)
	if len(groups) != 2 {
		t.Fatalf("launch groups len = %d, want 2", len(groups))
	}
	if got, want := groups[0].JobIDs, []int64{102}; len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("group 0 job ids = %v, want %v", got, want)
	}
	if groups[0].CostPerHourCents != 99 {
		t.Fatalf("group 0 cost = %d, want 99", groups[0].CostPerHourCents)
	}
	if groups[1].CostPerHourCents != 50 {
		t.Fatalf("group 1 cost = %d, want 50", groups[1].CostPerHourCents)
	}
}

func TestBuildLaunchGroups_OrdersPriorityJobsFirst(t *testing.T) {
	candidate := &CandidateResult{
		Groups: []InstanceGroup{
			{Jobs: []*db.Job{{ID: 101}, {ID: 102, Priority: 1}}},
		},
		Offers: []GroupOffer{{Offer: &cloud.Offer{CostPerHour: 0.99}}},
	}

	groups := buildLaunchGroups(candidate, nil)
	if len(groups) != 1 {
		t.Fatalf("launch groups len = %d, want 1", len(groups))
	}
	if got, want := groups[0].JobIDs, []int64{102, 101}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("group job ids = %v, want %v", got, want)
	}
	if groups[0].Priority != 1 {
		t.Fatalf("group priority = %d, want 1", groups[0].Priority)
	}
}

func TestApplyGroupOffer_MappedStatsDoNotRegressToProviderEmpty(t *testing.T) {
	split := []InstanceGroup{
		{
			GPUClass: "RTX-5090",
			GPUMemGB: 20,
			Jobs:     []*db.Job{{ID: 1229}},
		},
	}
	result := CandidateResult{
		Groups: split,
		Offers: []GroupOffer{
			{
				Group: split[0],
				// Simulate: provider search found offers, but they were filtered later.
				FilterStats: OfferFilterStats{
					RawCount:         20,
					AfterVRAM:        20,
					AfterCUDA:        0,
					CUDAFiltered:     20,
					CUDAImage:        "nvidia/cuda:12.4.1-runtime-ubuntu22.04",
					CUDAImageVersion: 12.4,
					CUDAMinRequired:  12.8,
					CUDAExampleGPU:   "RTX 5090",
				},
			},
		},
	}
	mapped := MapOffersToSplitGroups(split, result)
	if len(mapped) != 1 {
		t.Fatalf("mapped len = %d, want 1", len(mapped))
	}

	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	applyGroupOffer(&plan, split[0], mapped[0], nil, 0.95)
	reason := plan.BlockedReasons[1229]
	if strings.Contains(reason, ZeroOffersPrefix) {
		t.Fatalf("blocked reason regressed to provider-empty despite RawCount>0: %q", reason)
	}
	if !strings.Contains(reason, "CUDA compatibility") {
		t.Fatalf("blocked reason should mention CUDA compatibility, got: %q", reason)
	}
	diag := plan.BlockedDiagnoses[1229]
	if diag == nil {
		t.Fatal("BlockedDiagnoses[1229] missing, want a planner diagnosis carrier")
	}
	if diag.Category != PlannerBlockNoOffers {
		t.Fatalf("diagnosis category = %v, want PlannerBlockNoOffers", diag.Category)
	}
	if !diag.SearchCompleted || diag.OffersFound != 20 {
		t.Fatalf("diagnosis search = completed=%v found=%d, want completed with 20 raw offers", diag.SearchCompleted, diag.OffersFound)
	}
	if diag.FilterStage != FilterStageCUDA {
		t.Fatalf("filter stage = %q, want %q", diag.FilterStage, FilterStageCUDA)
	}
	if diag.Search.GPUClass != "RTX-5090" || diag.Search.MinGPUMemGB != 20 {
		t.Fatalf("diagnosis search = %+v, want the group's own constraints", diag.Search)
	}
}

func TestApplyGroupOffer_ZeroRawOffersCarriesNoFilterStage(t *testing.T) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{GPUClass: "A100", GPUMemGB: 80, Jobs: []*db.Job{{ID: 910}}}
	offer := GroupOffer{FilterStats: OfferFilterStats{RawCount: 0}}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	diag := plan.BlockedDiagnoses[910]
	if diag == nil {
		t.Fatal("BlockedDiagnoses[910] missing, want a planner diagnosis carrier")
	}
	if diag.Category != PlannerBlockNoOffers {
		t.Fatalf("diagnosis category = %v, want PlannerBlockNoOffers", diag.Category)
	}
	if !diag.SearchCompleted || diag.OffersFound != 0 {
		t.Fatalf("search = completed=%v found=%d, want completed with zero raw offers", diag.SearchCompleted, diag.OffersFound)
	}
	if diag.FilterStage != "" {
		t.Fatalf("filter stage = %q, want empty: nothing was filtered when the search returned nothing", diag.FilterStage)
	}
}

// The survival numbers ride the diagnosis only when the survival stage is the
// one that emptied the set. Launch groups share one survival override, so
// every job in the group carries the same numbers.
func TestApplyGroupOffer_SurvivalDiagnosisOnlyAtSurvivalStage(t *testing.T) {
	floor := 0.4
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group := InstanceGroup{
		GPUClass: "RTX-2080-Ti",
		Jobs: []*db.Job{
			{ID: 801, CLIResourceOverrides: &db.CLIResourceOverrides{MinSurvival: &floor}},
			{ID: 802, CLIResourceOverrides: &db.CLIResourceOverrides{MinSurvival: &floor}},
		},
	}
	offer := GroupOffer{FilterStats: OfferFilterStats{
		RawCount:             5,
		AfterHourlyRate:      5,
		SurvivalThreshold:    0.4,
		SurvivalRejected:     5,
		BestRejectedSurvival: 0.397,
		AfterSurvival:        0,
	}}

	applyGroupOffer(&plan, group, offer, nil, 0.95)

	for _, id := range []int64{801, 802} {
		diag := plan.BlockedDiagnoses[id]
		if diag == nil {
			t.Fatalf("BlockedDiagnoses[%d] missing", id)
		}
		if diag.FilterStage != FilterStageSurvival {
			t.Fatalf("job %d filter stage = %q, want %q", id, diag.FilterStage, FilterStageSurvival)
		}
		if diag.SurvivalThreshold != 0.4 || diag.SurvivalBestRejected != 0.397 {
			t.Fatalf("job %d survival = {threshold:%v best:%v}, want {0.4 0.397}", id, diag.SurvivalThreshold, diag.SurvivalBestRejected)
		}
	}

	// A different emptying stage leaves the survival fields unset even when
	// the stats carry survival counters from an earlier, non-emptying pass.
	plan2 := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	group2 := InstanceGroup{GPUClass: "A100", Jobs: []*db.Job{{ID: 803}}}
	offer2 := GroupOffer{FilterStats: OfferFilterStats{
		RawCount:             5,
		VRAMFiltered:         5,
		SurvivalThreshold:    0.4,
		SurvivalRejected:     5,
		BestRejectedSurvival: 0.397,
	}}
	applyGroupOffer(&plan2, group2, offer2, nil, 0.95)
	diag := plan2.BlockedDiagnoses[803]
	if diag == nil {
		t.Fatal("BlockedDiagnoses[803] missing")
	}
	if diag.FilterStage != FilterStageVRAM {
		t.Fatalf("filter stage = %q, want %q", diag.FilterStage, FilterStageVRAM)
	}
	if diag.SurvivalThreshold != 0 || diag.SurvivalBestRejected != 0 {
		t.Fatalf("survival fields = {%v %v}, want unset: the survival stage did not empty the set",
			diag.SurvivalThreshold, diag.SurvivalBestRejected)
	}
}

// The diagnosis names a stage only on evidence that it removed the last
// offers. Stages after it never ran, so their remaining-counts read zero too.
func TestFilterStageCodeRequiresEvidenceOfRemoval(t *testing.T) {
	tests := []struct {
		name  string
		stats OfferFilterStats
		want  string
	}{
		{"raw empty", OfferFilterStats{RawCount: 0}, ""},
		{"platform", OfferFilterStats{RawCount: 5, PlatformFiltered: 5}, FilterStagePlatform},
		{"sku memory", OfferFilterStats{RawCount: 5, AfterPlatform: 5, SKUMemoryFiltered: 5}, FilterStageSKUMemory},
		{"vram", OfferFilterStats{RawCount: 5, AfterPlatform: 5, AfterSKUMemory: 5, VRAMFiltered: 5}, FilterStageVRAM},
		{"interconnect, later counters zero", OfferFilterStats{RawCount: 5, AfterVRAM: 5, AfterGPUCount: 5, AfterHostRAM: 5, InterconnectFiltered: 5}, FilterStageInterconnect},
		{"cuda", OfferFilterStats{RawCount: 5, AfterInterconnect: 5, CUDAFiltered: 5}, FilterStageCUDA},
		{"provider driver", OfferFilterStats{RawCount: 5, AfterCUDA: 5, ProviderCompatibilityFiltered: 5}, FilterStageProviderDriver},
		{"forward compat", OfferFilterStats{RawCount: 5, AfterProvider: 5, ForwardCompatFiltered: 5}, FilterStageForwardCompat},
		{"torch arch", OfferFilterStats{RawCount: 5, AfterForward: 5, TorchArchFiltered: 5}, FilterStageTorchArch},
		{"hourly rate cap", OfferFilterStats{RawCount: 5, AfterTorchArch: 5, HourlyRateFiltered: 5}, FilterStageHourlyRateCap},
		{"survival", OfferFilterStats{RawCount: 5, AfterHourlyRate: 5, SurvivalRejected: 5}, FilterStageSurvival},
		{"no stage shows removal", OfferFilterStats{RawCount: 5}, ""},
		{"offers survive", OfferFilterStats{RawCount: 5, VRAMFiltered: 2, AfterVRAM: 3, AfterSurvival: 3}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := filterStageCode(tt.stats); got != tt.want {
				t.Fatalf("filterStageCode() = %q, want %q", got, tt.want)
			}
		})
	}
}

// Errors raised after a completed search say nothing about the market: they
// carry no offer_fetch_unavailable category, which would claim the search
// never ran.
func TestApplyGroupOffer_PostSearchErrorsCarryNoFetchCategory(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want PlannerBlockCategory
	}{
		{"snapshot missing", fmt.Errorf("%w: cached offer snapshot missing", ErrOfferSnapshotUnavailable), PlannerBlockOfferFetchUnavailable},
		{"machine affinity exhausted", ErrMachineAffinityUnsatisfied, 0},
		{"distinct machines exhausted", ErrDistinctMachinesExhausted, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
			group := InstanceGroup{GPUClass: "A100", Jobs: []*db.Job{{ID: 77}}}
			applyGroupOffer(&plan, group, GroupOffer{Err: tc.err}, nil, 0.95)
			diag := plan.BlockedDiagnoses[77]
			if diag == nil {
				t.Fatal("no diagnosis carrier")
			}
			if diag.Category != tc.want {
				t.Fatalf("category = %v, want %v", diag.Category, tc.want)
			}
			if diag.SearchCompleted {
				t.Fatal("an errored offer reported a completed search")
			}
		})
	}
}
