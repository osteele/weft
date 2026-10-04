package blockreason

import (
	"fmt"
	"strings"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/gpucatalog"
)

// DiagnosisSchema is the schema number carried by every Diagnosis. Bump it
// when the field set or a code's meaning changes incompatibly; additive
// fields keep the number.
const DiagnosisSchema = 1

// Category codes for Diagnosis.Category: stable snake_case names for the
// authoritative blocker. A code is set only where the construction site knows
// it; a diagnosis whose category is unknown omits the field rather than
// guessing. Documented in docs/design/daemon-subscription-api.md.
const (
	// CategoryNoOffers: the provider search completed and returned nothing,
	// or every returned offer was filtered out.
	CategoryNoOffers = "no_offers"
	// CategoryOfferFetchUnavailable: the market is unknown — the provider
	// search failed or no cached snapshot existed.
	CategoryOfferFetchUnavailable = "offer_fetch_unavailable"
	// CategoryInstancesIncompatible: reuse was the only avenue considered,
	// and every candidate instance rejected the job. No construction site
	// currently has that knowledge alone; reserved.
	CategoryInstancesIncompatible = "instances_incompatible"
	// CategoryRentalHeadroom: the run-rate/budget gate blocked the launch.
	CategoryRentalHeadroom = "rental_headroom"
	// CategoryBackoff: a retry cooldown gates placement.
	CategoryBackoff = "backoff"
	// CategoryPrecondition: a database-observable gate (dependency, checkpoint
	// publish pending, inventory awaiting host, paused).
	CategoryPrecondition = "precondition"
)

// Basis strings for provable Diagnosis outcomes. A basis always accompanies a
// structural true/false; the pair is omitted when weft cannot prove either.
const (
	// BasisOfferFetchUnavailable accompanies structural=false: the blocker is
	// by construction transient because the market state is unknown.
	BasisOfferFetchUnavailable = "the provider offer search did not complete, so the market is unknown; a later fetch can change the outcome"
	// BasisBackoff accompanies structural=false: the cooldown expires on a
	// clock with no accompanying write.
	BasisBackoff = "a retry cooldown gates placement and expires with the clock alone"
)

// CategoryForKind maps a BlockerKind to its diagnosis category for sites that
// hold only the kind. KindMarket and KindUnclassified return "": whether the
// market blocker is empty-search or fetch-unavailable is knowledge only the
// construction site has, and unclassified blockers have no stable category.
func CategoryForKind(kind BlockerKind) string {
	switch kind {
	case KindBudget:
		return CategoryRentalHeadroom
	case KindBackoff:
		return CategoryBackoff
	case KindPrecondition:
		return CategoryPrecondition
	default:
		return ""
	}
}

// Diagnosis is the versioned, machine-readable explanation of why an unplaced
// job is blocked, carried on Structured.Diagnosis and surfaced on the
// activity snapshot as `placement_diagnosis`. Unlike Structured's prose
// fields it is a contract: display clients may read its fields and codes
// directly. Every optional field follows one rule — omitted means unknown.
// A field must never be filled in by parsing a reason string.
type Diagnosis struct {
	Schema   int    `json:"schema"`
	Category string `json:"category,omitempty"`
	// Summary mirrors Structured.Summary: the one-sentence prose summary.
	Summary string           `json:"summary,omitempty"`
	Search  *DiagnosisSearch `json:"search,omitempty"`
	// FilterStage names the offer-filter stage that emptied the set, when
	// offers existed but filtering removed them all. Taken from
	// OfferFilterStats' own stages; omitted otherwise.
	FilterStage string `json:"filter_stage,omitempty"`
	// Survival carries the survival-filter outcome when FilterStage is
	// "survival": the floor that rejected every offer and the best predicted
	// survival among the rejects. Present only when the survival stage
	// emptied the set; omitted means the survival filter did not block the
	// job (or never ran).
	Survival *DiagnosisSurvival `json:"survival,omitempty"`
	// RejectedInstances carries the running instances that refused the job.
	RejectedInstances []DiagnosisRejectedInstance `json:"rejected_instances,omitempty"`
	// IncidentFingerprint mirrors Structured.Fingerprint.
	IncidentFingerprint string `json:"incident_fingerprint,omitempty"`
	// Structural is tri-state: nil (omitted) when weft cannot prove either
	// direction; true with StructuralBasis when waiting provably cannot help
	// under the current job spec and config; false with StructuralBasis when
	// the blocker is by construction transient.
	Structural      *bool  `json:"structural,omitempty"`
	StructuralBasis string `json:"structural_basis,omitempty"`
}

// DiagnosisSurvival records the survival-filter outcome that emptied the
// offer set. Threshold is the survival floor the planner applied to the job's
// launch group and BestRejected the highest predicted survival among the
// offers it rejected. Launch groups are keyed on each job's rental policy,
// survival override included, and an explicit per-job override replaces the
// planner default even when lower, so writing a per-job floor at or below
// BestRejected admits that offer on the next pass.
type DiagnosisSurvival struct {
	Threshold    float64 `json:"threshold"`
	BestRejected float64 `json:"best_rejected"`
}

// DiagnosisSearch is the launch search the planner ran for the job's own
// group, projected from cloud.OfferConstraints. OffersFound carries the raw
// provider count and is present only when the search completed; a failed or
// never-run search omits it (unknown is not zero).
type DiagnosisSearch struct {
	GPUClass       string  `json:"gpu_class,omitempty"`
	VRAMGBMin      int     `json:"vram_gb_min,omitempty"`
	DiskGBMin      int     `json:"disk_gb_min,omitempty"`
	NumGPUs        int     `json:"num_gpus,omitempty"`
	ReliabilityMin float64 `json:"reliability_min,omitempty"`
	DriverMin      int     `json:"driver_min,omitempty"`
	CUDAMin        string  `json:"cuda_min,omitempty"`
	Provider       string  `json:"provider,omitempty"`
	OffersFound    *int    `json:"offers_found,omitempty"`
}

// DiagnosisRejectedInstance records one running instance that refused the
// job. Reason is a stable code for the mismatch axis (the campaign reuse
// matcher's codes); Detail is the human-readable prose from the same verdict.
type DiagnosisRejectedInstance struct {
	InstanceID string `json:"instance_id"`
	// Label is the instance's GPU description (e.g. "RTX 4090 24GB") where
	// the capacity record has one.
	Label string `json:"label,omitempty"`
	// Reason is a stable mismatch code; Detail is the prose explanation.
	Reason string `json:"reason"`
	Detail string `json:"detail,omitempty"`
}

// NewDiagnosis returns a diagnosis stamped with the current schema version.
func NewDiagnosis() *Diagnosis {
	return &Diagnosis{Schema: DiagnosisSchema}
}

// DiagnosisSearchFromOfferConstraints projects the planner's offer
// constraints into the diagnosis search form. provider is the pinned
// provider, empty for any. When searchCompleted is true, offersFound is the
// raw provider count and is reported; otherwise the field stays omitted.
func DiagnosisSearchFromOfferConstraints(c cloud.OfferConstraints, provider string, offersFound int, searchCompleted bool) *DiagnosisSearch {
	s := &DiagnosisSearch{
		GPUClass:       strings.TrimSpace(c.GPUClass),
		VRAMGBMin:      c.MinGPUMemGB,
		DiskGBMin:      c.MinDiskGB,
		NumGPUs:        c.NumGPUs,
		ReliabilityMin: c.MinReliability,
		DriverMin:      c.MinDriverVersion,
		CUDAMin:        strings.TrimSpace(c.MinCUDAVersion),
		Provider:       strings.TrimSpace(provider),
	}
	if searchCompleted {
		found := offersFound
		s.OffersFound = &found
	}
	return s
}

// StructuralBasisForMemoryFloor returns the proof that no catalogued GPU
// matching the job's class can satisfy its per-GPU memory floor, or "" when
// there is no such proof. matchingParts are the catalogued part names the
// class matches, resolved by the caller with placement's own class matcher. An
// unknown or uncatalogued class is never structural: the catalog is
// incomplete, and an offer for a part it lacks can match an exact-model class.
// Likewise a matching part with no recorded capacities leaves no proof.
func StructuralBasisForMemoryFloor(gpuClass string, perGPUMemFloorGB int, matchingParts []string) string {
	if perGPUMemFloorGB <= 0 || len(matchingParts) == 0 {
		return ""
	}
	largest := 0
	for _, part := range matchingParts {
		sizes, ok := gpucatalog.MemorySizesGB(part)
		if !ok || len(sizes) == 0 {
			return ""
		}
		largest = max(largest, sizes[len(sizes)-1])
	}
	if perGPUMemFloorGB <= largest {
		return ""
	}
	return fmt.Sprintf("per-GPU memory floor %dGB exceeds every catalogued GPU matching class %q (largest %dGB)",
		perGPUMemFloorGB, strings.TrimSpace(gpuClass), largest)
}

// SetStructuralProof records the provably-unsatisfiable verdict.
func (d *Diagnosis) SetStructuralProof(basis string) {
	if d == nil || basis == "" {
		return
	}
	t := true
	d.Structural = &t
	d.StructuralBasis = basis
}

// SetTransient records the by-construction-transient verdict. A structural
// proof already present wins: it is the stronger claim and remains true even
// when the blocker is also transient.
func (d *Diagnosis) SetTransient(basis string) {
	if d == nil || d.Structural != nil {
		return
	}
	f := false
	d.Structural = &f
	d.StructuralBasis = basis
}

// settleDiagnosis backfills the diagnosis a construction site could not
// build: the kind-derived category, the summary mirror, the incident
// fingerprint mirror, and the transient verdict for the categories that are
// by construction temporary. A site-built diagnosis keeps its fields; only
// the mirrors and the transient default are applied.
func (s *Structured) settleDiagnosis(kind BlockerKind) {
	if s == nil {
		return
	}
	if s.Diagnosis == nil {
		category := CategoryForKind(kind)
		if category == "" {
			return
		}
		s.Diagnosis = NewDiagnosis()
		s.Diagnosis.Category = category
	}
	s.Diagnosis.Summary = strings.TrimSpace(s.Summary)
	s.Diagnosis.IncidentFingerprint = s.Fingerprint
	switch s.Diagnosis.Category {
	case CategoryOfferFetchUnavailable:
		s.Diagnosis.SetTransient(BasisOfferFetchUnavailable)
	case CategoryBackoff:
		s.Diagnosis.SetTransient(BasisBackoff)
	}
}
