package compat

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// InstanceInspectSchemaVersion identifies the JSON document emitted by
// `weft instance inspect --json`. It is the producer (Weft CLI) side of the
// instance-inspection contract consumed by external agents: consumers must
// treat any other value as an incompatible producer, and the producer must
// refuse to emit a document that fails InstanceInspect.Validate.
const InstanceInspectSchemaVersion = "weft.instance-inspect/v1"

// InstanceInspectClockProvenance names the clock behind
// InstanceInspectLifetime.ObservedAtUnix: the Weft controller's local wall
// clock. Consumers keep the value verbatim and never compare it against
// their own wall clock.
const InstanceInspectClockProvenance = "controller_local_wall"

// InstanceInspectAssessment categories.
const (
	InstanceInspectActive  = "active"
	InstanceInspectExpired = "expired"
	InstanceInspectUnknown = "unknown"
)

// InstanceInspectEndpoint states.
const (
	InstanceInspectEndpointBound   = "bound"
	InstanceInspectEndpointUnknown = "unknown"
)

// InstanceInspectProviderObservation states.
const (
	InstanceInspectObservationObserved    = "observed"
	InstanceInspectObservationNotFound    = "not_found"
	InstanceInspectObservationError       = "error"
	InstanceInspectObservationNotObserved = "not_observed"
	InstanceInspectObservationNoClient    = "no_provider_client"
	InstanceInspectObservationNotRecorded = "not_recorded"
)

// InstanceInspectProviderObservation sources.
const (
	InstanceInspectSourceProviderAPI  = "provider_api"
	InstanceInspectSourceNotRequested = "not_requested"
)

// InstanceInspectProjectAttribution states.
const (
	InstanceInspectProjectSingle    = "single"
	InstanceInspectProjectAmbiguous = "ambiguous"
	InstanceInspectProjectUnknown   = "unknown"
)

// InstanceInspectLifetime anchor names. declared_max_time is the launch's
// declared time budget measured from the provider-running (or launch) time
// (orchestration.RentalLifetimeEndUnix); grace_deadline is the
// controller-recorded grace deadline.
const (
	InstanceInspectAnchorDeclaredMaxTime = "declared_max_time"
	InstanceInspectAnchorGraceDeadline   = "grace_deadline"
)

var instanceInspectIDPattern = regexp.MustCompile(`^wi([0-9]+)$`)

// InstanceInspect is one cloud instance's recorded inspection document.
// Every optional value is a pointer: nil means unknown, never zero, and a
// nil value that has a discoverable cause is paired with an entry in
// Unknown naming the missing writer or observation prerequisite.
type InstanceInspect struct {
	SchemaVersion string `json:"schema_version"`
	// InstanceID is the exact Weft instance ID in CLI form ("wi42").
	InstanceID string `json:"instance_id"`
	// Provider is the recorded provider name; nil when the launch row does
	// not record one.
	Provider *string `json:"provider"`
	// ProviderInstanceID is what Weft recorded (or authoritatively observed)
	// of the provider identity. Weft never invents one: nil means no writer
	// has recorded the provider-assigned ID for this launch.
	ProviderInstanceID *string `json:"provider_instance_id"`
	// RecordedStatus is the launch row's own status (launches.status).
	RecordedStatus string `json:"recorded_status"`

	Endpoint            InstanceInspectEndpoint            `json:"endpoint"`
	Budget              InstanceInspectBudget              `json:"budget"`
	Lifetime            InstanceInspectLifetime            `json:"lifetime"`
	ProviderObservation InstanceInspectProviderObservation `json:"provider_observation"`

	// Unknown lists every required-ish value the document could not provide,
	// with the exact missing writer or observation prerequisite. Entries are
	// sorted by field name.
	Unknown []InstanceInspectUnknownField `json:"unknown"`
}

// InstanceInspectEndpoint is the SSH endpoint evidence. bound requires
// positive exact binding evidence: a fresh provider observation that names
// the same recorded provider instance ID and carries the host and port.
// Anything else is unknown with a cause, and every evidence field stays
// unset — an unbound endpoint never ships a plausible-looking host.
type InstanceInspectEndpoint struct {
	State          string  `json:"state"`
	Host           *string `json:"host"`
	User           *string `json:"user"`
	Port           *int    `json:"port"`
	BoundTo        *string `json:"bound_to"`
	Source         *string `json:"source"`
	ObservedAtUnix *int64  `json:"observed_at_unix"`
	UnknownCause   *string `json:"unknown_cause"`
}

// InstanceInspectBudget reports the launch's declared ceilings. Values are
// cents (consumers convert to dollars by /100) and only ever positive:
// unset and zero-value columns both stay nil so an undeclared budget is
// never reported as a zero budget.
type InstanceInspectBudget struct {
	Declared InstanceInspectDeclaredBudget `json:"declared"`
	// ProjectAttribution preserves ambiguity: a rental shared by jobs from
	// several projects stays ambiguous instead of guessing an owner.
	ProjectAttribution InstanceInspectProjectAttribution `json:"project_attribution"`
	// RentalBudgetID is the durable shared cumulative-budget scope
	// (launches.rental_budget_id). nil means the launch is recorded as
	// unbudgeted — a recorded absence, not an unknown.
	RentalBudgetID *int64 `json:"rental_budget_id"`
}

// InstanceInspectDeclaredBudget carries the launch row's declared ceilings.
type InstanceInspectDeclaredBudget struct {
	MaxTimeSeconds   *int64 `json:"max_time_seconds"`
	MaxSpendCents    *int64 `json:"max_spend_cents"`
	CostPerHourCents *int64 `json:"cost_per_hour_cents"`
}

// InstanceInspectProjectAttribution names the projects recorded on the
// instance's jobs. ambiguous means the rental hosts jobs from several
// projects; Weft records no per-project split, so no attribution is guessed.
type InstanceInspectProjectAttribution struct {
	State    string   `json:"state"`
	Projects []string `json:"projects"`
	Cause    *string  `json:"cause"`
}

// InstanceInspectLifetime is the controller's lifetime observation.
// ObservedAtUnix is a finite controller-clock timestamp with
// ClockProvenance naming its clock; consumers keep both verbatim.
type InstanceInspectLifetime struct {
	ObservedAtUnix  int64                     `json:"observed_at_unix"`
	ClockProvenance string                    `json:"clock_provenance"`
	Assessment      InstanceInspectAssessment `json:"assessment"`
}

// InstanceInspectAssessment classifies the lifetime. active always carries a
// positive RemainingSeconds computed on the controller from the named
// anchor; expired and unknown leave it unset (and unknown also leaves the
// anchor unset). Basis is always nonempty and states the evidence.
type InstanceInspectAssessment struct {
	Category         string  `json:"category"`
	Basis            string  `json:"basis"`
	RemainingSeconds *int64  `json:"remaining_seconds"`
	Anchor           *string `json:"anchor"`
}

// InstanceInspectProviderObservation reports one bounded provider-API
// observation, or why none was made. Ages are relative to the document's
// own observation; a failed refresh reports its error here and never erases
// the recorded facts or implies absence.
type InstanceInspectProviderObservation struct {
	Source         string  `json:"source"`
	State          string  `json:"state"`
	ProviderStatus *string `json:"provider_status"`
	ObservedAtUnix *int64  `json:"observed_at_unix"`
	AgeSeconds     *int64  `json:"age_seconds"`
	Error          *string `json:"error"`
}

// InstanceInspectUnknownField names one value the document cannot provide
// and the exact missing writer or observation prerequisite.
type InstanceInspectUnknownField struct {
	Field string `json:"field"`
	Cause string `json:"cause"`
}

// AddUnknownField appends one unknown-with-cause entry.
func (d *InstanceInspect) AddUnknownField(field, cause string) {
	d.Unknown = append(d.Unknown, InstanceInspectUnknownField{Field: field, Cause: cause})
}

// Validate checks the document against the published contract invariants.
// Producers must call it before emitting; a document that fails would lie
// to the consumer about identity, binding, or time.
func (d InstanceInspect) Validate() error {
	var problems []string
	if d.SchemaVersion != InstanceInspectSchemaVersion {
		problems = append(problems, fmt.Sprintf("schema_version = %q, want %q", d.SchemaVersion, InstanceInspectSchemaVersion))
	}
	m := instanceInspectIDPattern.FindStringSubmatch(d.InstanceID)
	if m == nil {
		problems = append(problems, fmt.Sprintf("instance_id = %q, want the exact Weft instance ID (wi<n>)", d.InstanceID))
	} else if n, err := strconv.Atoi(m[1]); err != nil || n <= 0 {
		problems = append(problems, fmt.Sprintf("instance_id = %q has a non-positive numeric suffix", d.InstanceID))
	}
	if d.Provider != nil && strings.TrimSpace(*d.Provider) == "" {
		problems = append(problems, "provider is present but blank; omit it (nil) instead")
	}
	if d.ProviderInstanceID != nil && strings.TrimSpace(*d.ProviderInstanceID) == "" {
		problems = append(problems, "provider_instance_id is present but blank; omit it (nil) instead")
	}
	if strings.TrimSpace(d.RecordedStatus) == "" {
		problems = append(problems, "recorded_status is blank; the launch row's status is always recorded")
	}
	problems = append(problems, d.validateEndpoint()...)
	problems = append(problems, d.validateBudget()...)
	problems = append(problems, d.validateLifetime()...)
	problems = append(problems, d.validateProviderObservation()...)
	for i, u := range d.Unknown {
		if strings.TrimSpace(u.Field) == "" || strings.TrimSpace(u.Cause) == "" {
			problems = append(problems, fmt.Sprintf("unknown[%d] must name a field and a cause", i))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("invalid %s document: %s", InstanceInspectSchemaVersion, strings.Join(problems, "; "))
	}
	return nil
}

func (d InstanceInspect) validateEndpoint() []string {
	e := d.Endpoint
	switch e.State {
	case InstanceInspectEndpointBound:
		var problems []string
		if e.Host == nil || strings.TrimSpace(*e.Host) == "" {
			problems = append(problems, "endpoint.state=bound requires host")
		}
		if e.User == nil || strings.TrimSpace(*e.User) == "" {
			problems = append(problems, "endpoint.state=bound requires user")
		}
		if e.Port == nil || *e.Port <= 0 {
			problems = append(problems, "endpoint.state=bound requires a positive port")
		}
		if e.BoundTo == nil || strings.TrimSpace(*e.BoundTo) == "" {
			problems = append(problems, "endpoint.state=bound requires bound_to")
		} else if d.ProviderInstanceID == nil || *e.BoundTo != *d.ProviderInstanceID {
			problems = append(problems, "endpoint.bound_to must equal provider_instance_id")
		}
		if e.Source == nil || *e.Source != InstanceInspectSourceProviderAPI {
			problems = append(problems, "endpoint.state=bound requires a provider_api source")
		}
		if e.ObservedAtUnix == nil || *e.ObservedAtUnix <= 0 {
			problems = append(problems, "endpoint.state=bound requires observed_at_unix")
		}
		if e.UnknownCause != nil {
			problems = append(problems, "endpoint.state=bound must not carry unknown_cause")
		}
		return problems
	case InstanceInspectEndpointUnknown:
		var problems []string
		if e.UnknownCause == nil || strings.TrimSpace(*e.UnknownCause) == "" {
			problems = append(problems, "endpoint.state=unknown requires unknown_cause")
		}
		for name, set := range map[string]bool{
			"host": e.Host != nil, "user": e.User != nil, "port": e.Port != nil,
			"bound_to": e.BoundTo != nil, "source": e.Source != nil, "observed_at_unix": e.ObservedAtUnix != nil,
		} {
			if set {
				problems = append(problems, fmt.Sprintf("endpoint.state=unknown must leave %s unset", name))
			}
		}
		return problems
	default:
		return []string{fmt.Sprintf("endpoint.state = %q, want bound or unknown", e.State)}
	}
}

func (d InstanceInspect) validateBudget() []string {
	var problems []string
	for name, v := range map[string]*int64{
		"budget.declared.max_time_seconds":    d.Budget.Declared.MaxTimeSeconds,
		"budget.declared.max_spend_cents":     d.Budget.Declared.MaxSpendCents,
		"budget.declared.cost_per_hour_cents": d.Budget.Declared.CostPerHourCents,
	} {
		if v != nil && *v <= 0 {
			problems = append(problems, fmt.Sprintf("%s must be positive when present; undeclared budgets stay unset, not zero", name))
		}
	}
	if d.Budget.RentalBudgetID != nil && *d.Budget.RentalBudgetID <= 0 {
		problems = append(problems, "budget.rental_budget_id must be positive when present; unbudgeted stays unset")
	}
	pa := d.Budget.ProjectAttribution
	switch pa.State {
	case InstanceInspectProjectSingle:
		if len(pa.Projects) != 1 {
			problems = append(problems, "project_attribution.state=single requires exactly one project")
		}
		if pa.Cause != nil {
			problems = append(problems, "project_attribution.state=single must not carry a cause")
		}
	case InstanceInspectProjectAmbiguous:
		if len(pa.Projects) < 2 {
			problems = append(problems, "project_attribution.state=ambiguous requires at least two projects")
		}
		if pa.Cause == nil || strings.TrimSpace(*pa.Cause) == "" {
			problems = append(problems, "project_attribution.state=ambiguous requires a cause")
		}
	case InstanceInspectProjectUnknown:
		if len(pa.Projects) != 0 {
			problems = append(problems, "project_attribution.state=unknown must leave projects empty")
		}
		if pa.Cause == nil || strings.TrimSpace(*pa.Cause) == "" {
			problems = append(problems, "project_attribution.state=unknown requires a cause")
		}
	default:
		problems = append(problems, fmt.Sprintf("project_attribution.state = %q, want single, ambiguous, or unknown", pa.State))
	}
	return problems
}

func (d InstanceInspect) validateLifetime() []string {
	l := d.Lifetime
	var problems []string
	if l.ObservedAtUnix <= 0 {
		problems = append(problems, "lifetime.observed_at_unix must be a finite positive controller timestamp")
	}
	if strings.TrimSpace(l.ClockProvenance) == "" {
		problems = append(problems, "lifetime.clock_provenance is required")
	}
	a := l.Assessment
	switch a.Category {
	case InstanceInspectActive:
		if a.RemainingSeconds == nil || *a.RemainingSeconds <= 0 {
			problems = append(problems, "assessment.category=active requires positive remaining_seconds")
		}
		if a.Anchor == nil || strings.TrimSpace(*a.Anchor) == "" {
			problems = append(problems, "assessment.category=active requires its anchor")
		}
	case InstanceInspectExpired:
		if a.RemainingSeconds != nil {
			problems = append(problems, "assessment.category=expired must not report remaining_seconds")
		}
	case InstanceInspectUnknown:
		if a.RemainingSeconds != nil || a.Anchor != nil {
			problems = append(problems, "assessment.category=unknown must leave remaining_seconds and anchor unset")
		}
	default:
		problems = append(problems, fmt.Sprintf("assessment.category = %q, want active, expired, or unknown", a.Category))
	}
	if strings.TrimSpace(a.Basis) == "" {
		problems = append(problems, "assessment.basis is required for every category")
	}
	return problems
}

func (d InstanceInspect) validateProviderObservation() []string {
	o := d.ProviderObservation
	var problems []string
	switch o.Source {
	case InstanceInspectSourceProviderAPI, InstanceInspectSourceNotRequested:
	default:
		return []string{fmt.Sprintf("provider_observation.source = %q, want provider_api or not_requested", o.Source)}
	}
	positiveAt := func() bool { return o.ObservedAtUnix != nil && *o.ObservedAtUnix > 0 }
	nonNegativeAge := func() bool { return o.AgeSeconds != nil && *o.AgeSeconds >= 0 }
	switch o.State {
	case InstanceInspectObservationObserved:
		if !positiveAt() || !nonNegativeAge() {
			problems = append(problems, "provider_observation.state=observed requires observed_at_unix and age_seconds")
		}
		if o.ProviderStatus == nil || strings.TrimSpace(*o.ProviderStatus) == "" {
			problems = append(problems, "provider_observation.state=observed requires provider_status")
		}
		if o.Error != nil {
			problems = append(problems, "provider_observation.state=observed must not carry an error")
		}
	case InstanceInspectObservationNotFound:
		if !positiveAt() || !nonNegativeAge() {
			problems = append(problems, "provider_observation.state=not_found requires observed_at_unix and age_seconds")
		}
		if o.Error != nil {
			problems = append(problems, "provider_observation.state=not_found must not carry an error")
		}
	case InstanceInspectObservationError:
		if !positiveAt() || o.Error == nil || strings.TrimSpace(*o.Error) == "" {
			problems = append(problems, "provider_observation.state=error requires observed_at_unix and the error")
		}
	case InstanceInspectObservationNotObserved:
		if o.Source != InstanceInspectSourceNotRequested {
			problems = append(problems, "provider_observation.state=not_observed requires source=not_requested")
		}
		if o.ProviderStatus != nil || o.ObservedAtUnix != nil || o.AgeSeconds != nil || o.Error != nil {
			problems = append(problems, "provider_observation.state=not_observed must leave the observation fields unset")
		}
	case InstanceInspectObservationNoClient:
		if o.Error == nil || strings.TrimSpace(*o.Error) == "" {
			problems = append(problems, "provider_observation.state=no_provider_client requires the error")
		}
		if o.ProviderStatus != nil || o.ObservedAtUnix != nil || o.AgeSeconds != nil {
			problems = append(problems, "provider_observation.state=no_provider_client must leave the observation fields unset")
		}
	case InstanceInspectObservationNotRecorded:
		if o.ProviderStatus != nil || o.ObservedAtUnix != nil || o.AgeSeconds != nil || o.Error != nil {
			problems = append(problems, "provider_observation.state=not_recorded must leave the observation fields unset")
		}
	default:
		problems = append(problems, fmt.Sprintf("provider_observation.state = %q, want observed, not_found, error, not_observed, no_provider_client, or not_recorded", o.State))
	}
	return problems
}
