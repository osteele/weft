package blockreason

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestCategoryForKind(t *testing.T) {
	tests := []struct {
		kind BlockerKind
		want string
	}{
		{KindBudget, CategoryRentalHeadroom},
		{KindBackoff, CategoryBackoff},
		{KindPrecondition, CategoryPrecondition},
		// The launch-kind category is site knowledge: whether a market
		// blocker is an empty search or a failed fetch cannot be derived
		// from the kind alone, so it maps to no category.
		{KindMarket, ""},
		{KindUnclassified, ""},
	}
	for _, tt := range tests {
		if got := CategoryForKind(tt.kind); got != tt.want {
			t.Errorf("CategoryForKind(%v) = %q, want %q", tt.kind, got, tt.want)
		}
	}
}

func TestDiagnosisSearchFromOfferConstraints(t *testing.T) {
	c := cloud.OfferConstraints{
		GPUClass:         "A100",
		MinGPUMemGB:      80,
		MinDiskGB:        60,
		MinReliability:   0.95,
		MinDriverVersion: 570,
		MinCUDAVersion:   "12.8",
		NumGPUs:          2,
	}
	s := DiagnosisSearchFromOfferConstraints(c, "vastai", 7, true)
	if s.GPUClass != "A100" || s.VRAMGBMin != 80 || s.DiskGBMin != 60 || s.NumGPUs != 2 ||
		s.ReliabilityMin != 0.95 || s.DriverMin != 570 || s.CUDAMin != "12.8" || s.Provider != "vastai" {
		t.Fatalf("search projection = %+v, want the constraint fields", s)
	}
	if s.OffersFound == nil || *s.OffersFound != 7 {
		t.Fatalf("OffersFound = %v, want 7 for a completed search", s.OffersFound)
	}

	// A search that did not complete omits the count: unknown is not zero.
	s = DiagnosisSearchFromOfferConstraints(c, "", 0, false)
	if s.OffersFound != nil {
		t.Fatalf("OffersFound = %v, want nil for an incomplete search", s.OffersFound)
	}
	if s.Provider != "" {
		t.Fatalf("Provider = %q, want empty when nothing is pinned", s.Provider)
	}
}

func TestStructuralBasisForMemoryFloor(t *testing.T) {
	tests := []struct {
		name    string
		class   string
		floorGB int
		parts   []string
		want    string
	}{
		{"no matching catalogued part is not proof", "H200X", 80, nil, ""},
		{"no floor", "RTX 3090", 0, []string{"RTX 3090"}, ""},
		{"floor above every matching part", "RTX 3090", 26, []string{"RTX 3090"}, `per-GPU memory floor 26GB exceeds every catalogued GPU matching class "RTX 3090" (largest 24GB)`},
		{"floor at the ceiling fits", "RTX 3090", 24, []string{"RTX 3090"}, ""},
		{"any larger matching part fits", "ampere+", 47, []string{"RTX 3090", "A100"}, ""},
		{"matching part without recorded capacities is not proof", "maxwell", 40, []string{"GTX 980"}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := StructuralBasisForMemoryFloor(tt.class, tt.floorGB, tt.parts); got != tt.want {
				t.Fatalf("StructuralBasisForMemoryFloor(%q, %d, %v) = %q, want %q", tt.class, tt.floorGB, tt.parts, got, tt.want)
			}
		})
	}
}

func TestDiagnosisJSONShape(t *testing.T) {
	f := false
	d := NewDiagnosis()
	d.Category = CategoryOfferFetchUnavailable
	d.Summary = "provider offer fetch unavailable; market unknown, Weft will retry"
	d.FilterStage = campaign.FilterStageVRAM
	d.IncidentFingerprint = "vastai/search-offers/empty-result:no-offers"
	d.Structural = &f
	d.StructuralBasis = BasisOfferFetchUnavailable
	d.Search = DiagnosisSearchFromOfferConstraints(cloud.OfferConstraints{GPUClass: "A100", MinGPUMemGB: 80}, "", 0, false)
	d.RejectedInstances = []DiagnosisRejectedInstance{{
		InstanceID: "wi3022",
		Label:      "RTX 4090 24GB",
		Reason:     "gpu_class_mismatch",
		Detail:     "GPU class mismatch: job=A100 instance=RTX 4090",
	}}

	encoded, err := json.Marshal(d)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var raw map[string]any
	if err := json.Unmarshal(encoded, &raw); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if raw["schema"] != float64(DiagnosisSchema) {
		t.Fatalf("schema = %v, want %d", raw["schema"], DiagnosisSchema)
	}
	if raw["category"] != CategoryOfferFetchUnavailable {
		t.Fatalf("category = %v, want %q", raw["category"], CategoryOfferFetchUnavailable)
	}
	for _, key := range []string{"search", "filter_stage", "rejected_instances", "incident_fingerprint", "structural", "structural_basis"} {
		if _, ok := raw[key]; !ok {
			t.Fatalf("encoded diagnosis missing %q: %s", key, encoded)
		}
	}
	if _, ok := raw["structural"]; !ok {
		t.Fatal("structural=false must still be encoded (omitempty only drops nil)")
	}

	// Unknown fields stay omitted.
	bare := NewDiagnosis()
	encoded, err = json.Marshal(bare)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	raw = map[string]any{}
	if err := json.Unmarshal(encoded, &raw); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	for _, key := range []string{"category", "summary", "search", "filter_stage", "rejected_instances", "incident_fingerprint", "structural", "structural_basis"} {
		if _, ok := raw[key]; ok {
			t.Fatalf("bare diagnosis unexpectedly carries %q: %s", key, encoded)
		}
	}
}

func TestStructuredDiagnosisRoundTrip(t *testing.T) {
	diagnosis := NewDiagnosis()
	diagnosis.Category = CategoryNoOffers
	diagnosis.Search = DiagnosisSearchFromOfferConstraints(cloud.OfferConstraints{GPUClass: "A100", MinGPUMemGB: 80}, "", 0, true)
	diagnosis.FilterStage = "survival"
	diagnosis.Survival = &DiagnosisSurvival{
		Threshold:    0.4,
		BestRejected: 0.397,
	}
	diagnosis.RejectedInstances = []DiagnosisRejectedInstance{{
		InstanceID: "wi3022",
		Label:      "RTX 4090 24GB",
		Reason:     "gpu_class_mismatch",
		Detail:     "GPU class mismatch: job=A100 instance=RTX 4090",
	}}
	s := &Structured{
		Summary:     "no offers from providers for gpu=A100",
		Launch:      "no offers from providers for gpu=A100",
		Fingerprint: "vastai/search-offers/empty-result:no-offers",
		Diagnosis:   diagnosis,
	}

	decoded := Parse(s.Marshal())
	if decoded == nil || decoded.Diagnosis == nil {
		t.Fatalf("Parse(Marshal()) lost the structured form: %v", decoded)
	}
	got := decoded.Diagnosis
	if got.Schema != DiagnosisSchema {
		t.Fatalf("schema = %d, want %d", got.Schema, DiagnosisSchema)
	}
	if got.Category != CategoryNoOffers {
		t.Fatalf("category = %q, want %q", got.Category, CategoryNoOffers)
	}
	if got.Search == nil || got.Search.OffersFound == nil || *got.Search.OffersFound != 0 {
		t.Fatalf("search round trip lost offers_found: %+v", got.Search)
	}
	if len(got.RejectedInstances) != 1 || got.RejectedInstances[0].Reason != "gpu_class_mismatch" ||
		got.RejectedInstances[0].Label != "RTX 4090 24GB" {
		t.Fatalf("rejected instances round trip = %+v", got.RejectedInstances)
	}
	if got.Survival == nil {
		t.Fatal("survival round trip lost the field, want it preserved")
	}
	if got.Survival.Threshold != 0.4 || got.Survival.BestRejected != 0.397 {
		t.Fatalf("survival round trip = %+v, want {0.4 0.397}", got.Survival)
	}
	if got.Structural != nil {
		t.Fatalf("structural = %v, want omitted", got.Structural)
	}

	// A row written before the diagnosis existed decodes with none: the
	// client falls back to the prose.
	old := Parse((&Structured{Summary: "old block", Launch: "old block"}).Marshal())
	if old == nil || old.Diagnosis != nil {
		t.Fatalf("old row decoded with diagnosis %v, want nil", old)
	}
}

func TestDiagnosisRoundTripThroughPlacementBlocked(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "", "python train.py", "blocked job", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	s := &Structured{
		Summary: "no offers from providers for gpu=A100",
		Launch:  "no offers from providers for gpu=A100",
		Diagnosis: func() *Diagnosis {
			d := NewDiagnosis()
			d.Category = CategoryNoOffers
			d.Search = DiagnosisSearchFromOfferConstraints(cloud.OfferConstraints{GPUClass: "A100", MinGPUMemGB: 80}, "", 0, true)
			d.FilterStage = "survival"
			d.Survival = &DiagnosisSurvival{Threshold: 0.4, BestRejected: 0.397}
			return d
		}(),
	}
	if err := db.SetJobPlacementBlocked(database, jobID, s.Marshal()); err != nil {
		t.Fatalf("SetJobPlacementBlocked: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	got := ForJob(job)
	if got == nil || got.Diagnosis == nil {
		t.Fatalf("ForJob() = %v, want the persisted diagnosis", got)
	}
	if got.Diagnosis.Category != CategoryNoOffers || got.Diagnosis.Schema != DiagnosisSchema {
		t.Fatalf("persisted diagnosis = %+v, want schema %d no_offers", got.Diagnosis, DiagnosisSchema)
	}
	if got.Diagnosis.Search == nil || got.Diagnosis.Search.GPUClass != "A100" {
		t.Fatalf("persisted search = %+v, want gpu_class A100", got.Diagnosis.Search)
	}
	if got.Diagnosis.Survival == nil || got.Diagnosis.Survival.Threshold != 0.4 ||
		got.Diagnosis.Survival.BestRejected != 0.397 {
		t.Fatalf("persisted survival = %+v, want {0.4 0.397}", got.Diagnosis.Survival)
	}

	// An old row without a diagnosis decodes with none.
	if err := db.SetJobPlacementBlocked(database, jobID, (&Structured{Summary: "old block", Launch: "old block"}).Marshal()); err != nil {
		t.Fatalf("SetJobPlacementBlocked(old): %v", err)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID(old): %v", err)
	}
	if got = ForJob(job); got == nil || got.Diagnosis != nil {
		t.Fatalf("ForJob(old row) = %v, want a structured form with no diagnosis", got)
	}
}

func TestSettleDiagnosisKindMapping(t *testing.T) {
	// A budget verdict settles with the rental_headroom category and the
	// summary mirror, even when the probe produced no diagnosis of its own.
	vb := &VerdictBuilder{}
	vb.SetLaunchBlocker(KindBudget, "no rental headroom")
	vb.AddReuseDiagnostic("could not reuse running instances: wi12 RTX 4090 24GB: gpu_class_mismatch")
	flat, s := vb.Settle(func(_ BlockerKind, launch string) *Structured {
		return &Structured{Summary: launch, Launch: launch, Reuse: []ReuseRejection{{Instance: "wi12", Reason: "gpu_class_mismatch"}}}
	})
	if s == nil || s.Diagnosis == nil {
		t.Fatalf("Settle() = (%q, %v), want a diagnosis", flat, s)
	}
	if s.Diagnosis.Category != CategoryRentalHeadroom {
		t.Fatalf("category = %q, want %q", s.Diagnosis.Category, CategoryRentalHeadroom)
	}
	if s.Diagnosis.Schema != DiagnosisSchema {
		t.Fatalf("schema = %d, want %d", s.Diagnosis.Schema, DiagnosisSchema)
	}
	if s.Diagnosis.Summary != strings.TrimSpace(s.Summary) || s.Diagnosis.Summary == "" {
		t.Fatalf("summary mirror = %q, want the structured summary %q", s.Diagnosis.Summary, s.Summary)
	}
	if s.Diagnosis.Structural != nil {
		t.Fatalf("structural = %v, want omitted for a market-emptiness class of blocker", s.Diagnosis.Structural)
	}

	// A backoff verdict is transient by construction.
	vb = &VerdictBuilder{}
	vb.SetLaunchBlocker(KindBackoff, "reuse backoff 45s remaining (after 2 failed submit(s))")
	vb.AddReuseDiagnostic("reuse backoff 45s remaining")
	_, s = vb.Settle(func(_ BlockerKind, launch string) *Structured {
		return &Structured{Summary: launch, Launch: launch}
	})
	if s == nil || s.Diagnosis == nil {
		t.Fatalf("Settle(backoff) = %v, want a diagnosis", s)
	}
	if s.Diagnosis.Category != CategoryBackoff {
		t.Fatalf("category = %q, want %q", s.Diagnosis.Category, CategoryBackoff)
	}
	if s.Diagnosis.Structural == nil || *s.Diagnosis.Structural {
		t.Fatalf("structural = %v, want false", s.Diagnosis.Structural)
	}
	if s.Diagnosis.StructuralBasis != BasisBackoff {
		t.Fatalf("structural basis = %q, want the backoff basis", s.Diagnosis.StructuralBasis)
	}

	// An unclassifiable verdict attaches no diagnosis.
	vb = &VerdictBuilder{}
	vb.SetLaunchBlocker(KindUnclassified, "provider launch failed: test outage")
	vb.AddReuseDiagnostic("could not reuse wi12")
	_, s = vb.Settle(func(_ BlockerKind, launch string) *Structured {
		return &Structured{Summary: launch, Launch: launch}
	})
	if s == nil {
		t.Fatalf("Settle(unclassified) = nil, want a structured form")
	}
	if s.Diagnosis != nil {
		t.Fatalf("diagnosis = %+v, want none when no site could classify the blocker", s.Diagnosis)
	}
}

func TestSettleFetchUnavailableIsTransientWithNoOfferCount(t *testing.T) {
	// The planner blocked on a failed fetch: the site-built diagnosis names
	// the category with the search attached but no offer count, and settle
	// marks the blocker transient by construction.
	vb := &VerdictBuilder{}
	vb.SetLaunchBlocker(KindMarket, "planner: provider offer fetch unavailable")
	plannerDiag := NewDiagnosis()
	plannerDiag.Category = CategoryOfferFetchUnavailable
	plannerDiag.Search = DiagnosisSearchFromOfferConstraints(cloud.OfferConstraints{GPUClass: "A100", MinGPUMemGB: 80}, "", 0, false)
	planner := &Structured{
		Summary:   "planner: provider offer fetch unavailable",
		Launch:    "planner: provider offer fetch unavailable",
		Diagnosis: plannerDiag,
	}
	vb.SetPlannerStructured(planner)
	_, s := vb.Settle(nil)
	if s == nil || s.Diagnosis == nil {
		t.Fatalf("Settle(fetch unavailable) = %v, want the planner diagnosis", s)
	}
	if s.Diagnosis.Category != CategoryOfferFetchUnavailable {
		t.Fatalf("category = %q, want %q", s.Diagnosis.Category, CategoryOfferFetchUnavailable)
	}
	if s.Diagnosis.Search == nil || s.Diagnosis.Search.OffersFound != nil {
		t.Fatalf("search = %+v, want offers_found omitted for a failed fetch", s.Diagnosis.Search)
	}
	if s.Diagnosis.Structural == nil || *s.Diagnosis.Structural {
		t.Fatalf("structural = %v, want false: an unknown market is by construction transient", s.Diagnosis.Structural)
	}
	if s.Diagnosis.StructuralBasis != BasisOfferFetchUnavailable {
		t.Fatalf("structural basis = %q, want the fetch-unavailable basis", s.Diagnosis.StructuralBasis)
	}
}

func TestSettleDiagnosisMirrorsFingerprintAndKeepsSiteDiagnosis(t *testing.T) {
	// A site-built diagnosis (the planner lift) keeps its fields; settle only
	// mirrors summary and fingerprint.
	vb := &VerdictBuilder{}
	vb.SetLaunchBlocker(KindMarket, "planner: no offers from providers for gpu=A100")
	plannerDiag := NewDiagnosis()
	plannerDiag.Category = CategoryNoOffers
	planner := &Structured{
		Summary:     "planner: no offers from providers for gpu=A100",
		Launch:      "planner: no offers from providers for gpu=A100",
		Fingerprint: "vastai/search-offers/empty-result:no-offers",
		Diagnosis:   plannerDiag,
	}
	vb.SetPlannerStructured(planner)
	_, s := vb.Settle(nil)
	if s == nil || s.Diagnosis == nil || s.Diagnosis.Category != CategoryNoOffers {
		t.Fatalf("Settle(planner) = %v, want the site diagnosis kept", s)
	}
	if s.Diagnosis.IncidentFingerprint != "vastai/search-offers/empty-result:no-offers" {
		t.Fatalf("incident fingerprint = %q, want the structured fingerprint mirror", s.Diagnosis.IncidentFingerprint)
	}
	if s.Diagnosis.Summary == "" {
		t.Fatalf("summary mirror = %q, want non-empty", s.Diagnosis.Summary)
	}

	// A structural proof outranks the transient default: SetTransient keeps
	// an existing true.
	proved := NewDiagnosis()
	proved.Category = CategoryOfferFetchUnavailable
	proved.SetStructuralProof("no GPU in the catalog matches class \"H200X\"")
	proved.SetTransient(BasisOfferFetchUnavailable)
	if proved.Structural == nil || !*proved.Structural {
		t.Fatalf("structural = %v, want the proof kept over the transient default", proved.Structural)
	}
}
