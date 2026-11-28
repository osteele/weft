package cmd

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/orchestration"
	"github.com/spf13/cobra"
)

// instanceInspectCmd reports one cloud instance's recorded facts as the
// versioned weft.instance-inspect/v1 document (internal/compat). Default
// inspection is read-only recorded facts; --sync explicitly asks for one
// bounded provider observation. The command never mutates provider, R2, or
// database state, and unknown observations never authorize any action.
var instanceInspectCmd = &cobra.Command{
	Use:   "inspect <instance-id>",
	Short: "Report recorded facts about a cloud instance as versioned JSON for external consumers",
	Long: `Report one cloud instance's recorded facts — provider identity, SSH
endpoint binding evidence, declared budget ceilings, and lifetime — as the
versioned weft.instance-inspect/v1 JSON document.

Without --sync the document contains only recorded facts and says so: values
whose writer has not run stay explicitly unknown with the missing writer or
observation prerequisite named. --sync performs one bounded provider
observation through the same provider adapters as instance status and audit;
a failed refresh is reported as an error in the document and never erases
recorded facts or implies absence.

The command is hub-only and read-only: it never mutates provider resources,
R2 objects, or the database.`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runInstanceInspect,
}

var instanceInspectJSON bool
var instanceInspectSync bool

func init() {
	instanceCmd.AddCommand(instanceInspectCmd)
	instanceInspectCmd.Flags().BoolVar(&instanceInspectJSON, "json", false, "Emit the weft.instance-inspect/v1 JSON document")
	instanceInspectCmd.Flags().BoolVar(&instanceInspectSync, "sync", false, "Perform one bounded provider observation before reporting")
}

// instanceInspectProviderObservation is the bounded provider-API observation
// result, shaped like the instance-audit observation but carrying the SSH
// endpoint fields the contract needs.
type instanceInspectProviderObservation struct {
	state          string // compat.InstanceInspectObservation* values
	providerStatus string
	providerID     string
	sshHost        string
	sshPort        int
	observedAt     time.Time
	err            error
}

var instanceInspectCloudClientForProvider = cloudClientForDBInstance

// instanceInspectNow is the controller clock. It is injected so tests can
// pin the active/expired classification to exact controller-clock math.
var instanceInspectNow = func() time.Time { return time.Now() }

// instanceInspectObserveProvider performs the bounded provider observation
// through the existing provider adapter path. Every failure mode keeps the
// recorded facts intact and is reported as its own observation state.
var instanceInspectObserveProvider = func(launch *db.Launch, now time.Time) instanceInspectProviderObservation {
	providerID := strings.TrimSpace(launch.EffectiveProviderID())
	if providerID == "" {
		return instanceInspectProviderObservation{state: compat.InstanceInspectObservationNotRecorded}
	}
	client := instanceInspectCloudClientForProvider(launch.Provider)
	if client == nil {
		return instanceInspectProviderObservation{
			state: compat.InstanceInspectObservationNoClient,
			err:   fmt.Errorf("no client for provider %q", launch.Provider),
		}
	}
	attemptedAt := now.UTC()
	inst, err := client.ShowInstance(providerID)
	if errors.Is(err, cloud.ErrInstanceNotFound) {
		return instanceInspectProviderObservation{state: compat.InstanceInspectObservationNotFound, observedAt: attemptedAt}
	}
	if err != nil {
		return instanceInspectProviderObservation{state: compat.InstanceInspectObservationError, err: err, observedAt: attemptedAt}
	}
	if inst == nil || strings.TrimSpace(inst.Status) == "" {
		return instanceInspectProviderObservation{
			state:      compat.InstanceInspectObservationError,
			err:        fmt.Errorf("provider returned no instance status"),
			observedAt: attemptedAt,
		}
	}
	return instanceInspectProviderObservation{
		state:          compat.InstanceInspectObservationObserved,
		providerStatus: inst.Status,
		providerID:     inst.ProviderID,
		sshHost:        inst.SSHHost,
		sshPort:        inst.SSHPort,
		observedAt:     attemptedAt,
	}
}

func runInstanceInspect(cmd *cobra.Command, args []string) error {
	instanceID, err := ids.ParseInstanceID(args[0])
	if err != nil {
		return usageErrorf("invalid instance ID %q", args[0])
	}

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		return fmt.Errorf("get instance %s: %w", ids.FormatInstanceID(instanceID), err)
	}
	if ci == nil {
		return fmt.Errorf("instance %s not found", ids.FormatInstanceID(instanceID))
	}
	projects, err := instanceInspectProjects(database, ci.ID)
	if err != nil {
		return fmt.Errorf("get instance %s projects: %w", ids.FormatInstanceID(instanceID), err)
	}

	now := instanceInspectNow().UTC()
	var obs instanceInspectProviderObservation
	if instanceInspectSync {
		obs = instanceInspectObserveProvider(ci, now)
	} else {
		obs = instanceInspectProviderObservation{state: compat.InstanceInspectObservationNotObserved}
	}

	doc := buildInstanceInspectDocument(ci, projects, obs, now)
	if err := doc.Validate(); err != nil {
		return fmt.Errorf("refusing to emit an invalid %s document: %w", compat.InstanceInspectSchemaVersion, err)
	}
	if instanceInspectJSON {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(doc)
	}
	writeInstanceInspectText(cmd.OutOrStdout(), doc)
	return nil
}

// instanceInspectProjects returns the sorted distinct projects recorded on
// the instance's jobs, including historical attempts. Empty when no job
// records a project.
func instanceInspectProjects(database *sql.DB, instanceID int64) ([]string, error) {
	jobs, err := db.GetLaunchJobsIncludingAttempts(database, instanceID)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	for _, job := range jobs {
		if job == nil {
			continue
		}
		if project := strings.TrimSpace(job.Project); project != "" {
			seen[project] = struct{}{}
		}
	}
	projects := make([]string, 0, len(seen))
	for project := range seen {
		projects = append(projects, project)
	}
	slices.Sort(projects)
	return projects, nil
}

func buildInstanceInspectDocument(ci *db.Launch, projects []string, obs instanceInspectProviderObservation, now time.Time) *compat.InstanceInspect {
	doc := &compat.InstanceInspect{
		SchemaVersion:  compat.InstanceInspectSchemaVersion,
		InstanceID:     ids.FormatInstanceID(ci.ID),
		RecordedStatus: ci.Status,
		Unknown:        []compat.InstanceInspectUnknownField{},
	}

	if provider := strings.TrimSpace(ci.Provider); provider != "" {
		doc.Provider = &provider
	} else {
		doc.AddUnknownField("provider",
			"launches.provider is empty: the launch path records the provider when it launches, so this row never completed a provider launch")
	}
	providerID := strings.TrimSpace(ci.EffectiveProviderID())
	if providerID != "" {
		doc.ProviderInstanceID = &providerID
	} else {
		doc.AddUnknownField("provider_instance_id",
			"launches.provider_instance_id is unset: the writer is the launch path's post-create readback (the provider-assigned ID is recorded after provider create), so pre-create, failed-create, and legacy rows have none; no provider identity is invented")
	}

	doc.Endpoint = instanceInspectEndpointDocument(ci, providerID, obs)
	doc.Budget = instanceInspectBudgetDocument(ci, projects, doc)
	doc.Lifetime = instanceInspectLifetimeDocument(ci, now)
	doc.ProviderObservation = instanceInspectObservationDocument(obs, now)
	slices.SortFunc(doc.Unknown, func(a, b compat.InstanceInspectUnknownField) int {
		return strings.Compare(a.Field, b.Field)
	})
	return doc
}

// instanceInspectEndpointDocument reports the SSH endpoint. bound requires
// positive exact binding evidence — a fresh provider observation that names
// the same recorded provider instance ID and carries the host and port —
// so an unrelated hostname, provider name, or default is never a binding.
func instanceInspectEndpointDocument(ci *db.Launch, providerID string, obs instanceInspectProviderObservation) compat.InstanceInspectEndpoint {
	endpoint := compat.InstanceInspectEndpoint{State: compat.InstanceInspectEndpointUnknown}
	switch {
	case providerID == "":
		endpoint.UnknownCause = ptrInstanceInspect("no provider instance ID is recorded for this launch, so no endpoint can be bound to one; the observation prerequisite is the launch path's post-create provider-ID readback")
	case obs.state == compat.InstanceInspectObservationNotRecorded:
		endpoint.UnknownCause = ptrInstanceInspect("the provider observation did not run: the recorded provider instance ID was missing at observation time")
	case obs.state == compat.InstanceInspectObservationNotObserved:
		endpoint.UnknownCause = ptrInstanceInspect("endpoint binding requires a fresh provider observation of this exact instance; pass --sync (source: provider ShowInstance for the recorded provider instance ID)")
	case obs.state == compat.InstanceInspectObservationNoClient:
		endpoint.UnknownCause = ptrInstanceInspect(fmt.Sprintf("no provider client for provider %q, so the endpoint could not be observed: %v", ci.Provider, obs.err))
	case obs.state == compat.InstanceInspectObservationError:
		endpoint.UnknownCause = ptrInstanceInspect(fmt.Sprintf("provider observation failed (%v); the recorded facts stand and the binding stays unknown — a failed refresh is not evidence of an absent endpoint", obs.err))
	case obs.state == compat.InstanceInspectObservationNotFound:
		endpoint.UnknownCause = ptrInstanceInspect("the provider reports no such instance; that absence is not an endpoint, and the recorded provider instance ID stands")
	case obs.providerID == "" || obs.providerID != providerID:
		endpoint.UnknownCause = ptrInstanceInspect(fmt.Sprintf("the provider observation names provider instance %q, not the recorded %q; a mismatched observation is never treated as a binding", obs.providerID, providerID))
	case strings.TrimSpace(obs.sshHost) == "" || obs.sshPort <= 0:
		endpoint.UnknownCause = ptrInstanceInspect("the provider observation carries no SSH host and port for this instance")
	default:
		user, ok := instanceInspectEndpointUser(obs.sshHost)
		if !ok {
			endpoint.UnknownCause = ptrInstanceInspect("could not derive the SSH user from weft's canonical cloud SSH target for the observed host")
			return endpoint
		}
		host := obs.sshHost
		port := obs.sshPort
		source := compat.InstanceInspectSourceProviderAPI
		observedAt := obs.observedAt.Unix()
		endpoint = compat.InstanceInspectEndpoint{
			State:          compat.InstanceInspectEndpointBound,
			Host:           &host,
			User:           &user,
			Port:           &port,
			BoundTo:        &providerID,
			Source:         &source,
			ObservedAtUnix: &observedAt,
		}
	}
	return endpoint
}

// instanceInspectEndpointUser derives the endpoint user from cloud's
// canonical cloud SSH target — the target `weft instance ssh` and every
// cloud SSH command path actually use — rather than a new default.
func instanceInspectEndpointUser(sshHost string) (string, bool) {
	target := cloud.InstanceSSHTarget(&cloud.Instance{SSHHost: sshHost})
	user, rest, ok := strings.Cut(target, "@")
	if !ok || strings.TrimSpace(user) == "" || strings.TrimSpace(rest) == "" {
		return "", false
	}
	return user, true
}

func instanceInspectBudgetDocument(ci *db.Launch, projects []string, doc *compat.InstanceInspect) compat.InstanceInspectBudget {
	budget := compat.InstanceInspectBudget{
		Declared: compat.InstanceInspectDeclaredBudget{
			MaxTimeSeconds:   instanceInspectPositiveSeconds(ci.MaxTimeSeconds),
			MaxSpendCents:    instanceInspectPositiveCents(ci.MaxSpendCents),
			CostPerHourCents: instanceInspectPositiveCents(ci.CostPerHourCents),
		},
	}
	if budget.Declared.MaxTimeSeconds == nil {
		doc.AddUnknownField("budget.declared.max_time_seconds",
			"launches.max_time_seconds is unset: no declared time budget was recorded for this rental (writer: launch authorization records the job time caps / --max-time at launch); unset is not a zero budget")
	}
	if budget.Declared.MaxSpendCents == nil {
		doc.AddUnknownField("budget.declared.max_spend_cents",
			"launches.max_spend_cents is unset: no declared spend ceiling was recorded for this rental (writer: launch authorization records independent instance --max-spend / reservation caps at launch; legacy ambiguous caps remain instance-total); unset is not a zero ceiling")
	}
	if budget.Declared.CostPerHourCents == nil {
		doc.AddUnknownField("budget.declared.cost_per_hour_cents",
			"launches.cost_per_hour_cents is unset: the launch recorded no selected offer rate (writer: the launch path records the offer's hourly rate at launch); live provider rates are not substituted into this declared field")
	}
	if ci.RentalBudgetID > 0 {
		id := ci.RentalBudgetID
		budget.RentalBudgetID = &id
	}
	budget.ProjectAttribution = instanceInspectProjectAttribution(projects)
	return budget
}

// instanceInspectProjectAttribution preserves ambiguity: a rental shared by
// jobs from several projects stays ambiguous rather than guessing which
// project owns the rental or its budget.
func instanceInspectProjectAttribution(projects []string) compat.InstanceInspectProjectAttribution {
	switch len(projects) {
	case 1:
		return compat.InstanceInspectProjectAttribution{
			State:    compat.InstanceInspectProjectSingle,
			Projects: projects,
		}
	case 0:
		cause := "no project is recorded on this instance's jobs: project ownership is unproven or predates project recording, so no attribution is claimed"
		return compat.InstanceInspectProjectAttribution{
			State:    compat.InstanceInspectProjectUnknown,
			Projects: []string{},
			Cause:    &cause,
		}
	default:
		cause := fmt.Sprintf("this rental hosts jobs from %d projects (%s); Weft records no per-project split of the rental's budget or cost, so attribution stays ambiguous",
			len(projects), strings.Join(projects, ", "))
		return compat.InstanceInspectProjectAttribution{
			State:    compat.InstanceInspectProjectAmbiguous,
			Projects: projects,
			Cause:    &cause,
		}
	}
}

// instanceInspectLifetimeDocument classifies the lifetime on the controller
// clock. Active instances compute remaining seconds from the same
// controller-recorded anchors the rest of weft uses: the grace deadline
// while the instance is in grace, otherwise orchestration's declared
// max-time anchor. No foreign wall clock is subtracted.
func instanceInspectLifetimeDocument(ci *db.Launch, now time.Time) compat.InstanceInspectLifetime {
	lifetime := compat.InstanceInspectLifetime{
		ObservedAtUnix:  now.Unix(),
		ClockProvenance: compat.InstanceInspectClockProvenance,
	}
	assessment := compat.InstanceInspectAssessment{Category: compat.InstanceInspectUnknown}

	switch {
	case ci.IsTerminal():
		basis := fmt.Sprintf("the launch is terminal (status %q", ci.Status)
		if ended := instanceInspectUnixSeconds(ci.EndedAt); ended > 0 {
			basis += fmt.Sprintf(", ended_at %d on the controller clock", ended)
		}
		basis += "); the rental lifetime is over, so no remaining time is reported"
		assessment.Category = compat.InstanceInspectExpired
		assessment.Basis = basis
	case ci.Status == db.LaunchStatusGrace && ci.GraceDeadline != nil && *ci.GraceDeadline > 0:
		anchor := compat.InstanceInspectAnchorGraceDeadline
		assessment.Anchor = &anchor
		remaining := *ci.GraceDeadline - now.Unix()
		if remaining > 0 {
			assessment.Category = compat.InstanceInspectActive
			assessment.RemainingSeconds = &remaining
			assessment.Basis = fmt.Sprintf("the controller-recorded grace deadline %d is %d seconds in the future on the controller clock; grace extension moves the authorized end",
				*ci.GraceDeadline, remaining)
		} else {
			assessment.Category = compat.InstanceInspectExpired
			assessment.Basis = fmt.Sprintf("the controller-recorded grace deadline %d passed %d seconds ago on the controller clock; grace expiry ends the session",
				*ci.GraceDeadline, -remaining)
		}
	default:
		end, ok := orchestration.RentalLifetimeEndUnix(ci)
		if !ok {
			assessment.Category = compat.InstanceInspectUnknown
			assessment.Basis = "no controller-recorded expiry anchor: launches.max_time_seconds is unset or nonpositive, there is no grace deadline (the launch is not in grace), and no usable start anchor; the writers are launch authorization (max_time_seconds) and the grace-extend path (grace_deadline), so remaining time stays unknown rather than assuming unbounded"
			return lifetimeWith(lifetime, assessment)
		}
		anchor := compat.InstanceInspectAnchorDeclaredMaxTime
		assessment.Anchor = &anchor
		remaining := end - now.Unix()
		anchorBasis := fmt.Sprintf("the declared time budget of %d seconds from the controller-recorded start anchor (provider running time, or launch time when never recorded) ends at %d", ci.MaxTimeSeconds, end)
		if remaining > 0 {
			assessment.Category = compat.InstanceInspectActive
			assessment.RemainingSeconds = &remaining
			assessment.Basis = anchorBasis + fmt.Sprintf(", %d seconds in the future on the controller clock", remaining)
		} else {
			assessment.Category = compat.InstanceInspectExpired
			assessment.Basis = anchorBasis + fmt.Sprintf(", which passed %d seconds ago on the controller clock while the launch is still recorded %q", -remaining, ci.Status)
		}
	}
	return lifetimeWith(lifetime, assessment)
}

func lifetimeWith(lifetime compat.InstanceInspectLifetime, assessment compat.InstanceInspectAssessment) compat.InstanceInspectLifetime {
	lifetime.Assessment = assessment
	return lifetime
}

func instanceInspectObservationDocument(obs instanceInspectProviderObservation, now time.Time) compat.InstanceInspectProviderObservation {
	observation := compat.InstanceInspectProviderObservation{
		Source: compat.InstanceInspectSourceProviderAPI,
		State:  obs.state,
	}
	observedAt := int64(0)
	if !obs.observedAt.IsZero() {
		observedAt = obs.observedAt.Unix()
		observation.ObservedAtUnix = &observedAt
		age := now.Unix() - observedAt
		if age < 0 {
			age = 0
		}
		observation.AgeSeconds = &age
	}
	if obs.err != nil {
		message := obs.err.Error()
		observation.Error = &message
	}
	switch obs.state {
	case compat.InstanceInspectObservationObserved:
		status := obs.providerStatus
		observation.ProviderStatus = &status
	case compat.InstanceInspectObservationNotObserved:
		observation.Source = compat.InstanceInspectSourceNotRequested
	case compat.InstanceInspectObservationNotRecorded:
		observation.Error = nil
	}
	return observation
}

// writeInstanceInspectText renders the same facts as the JSON document for
// human readers; --json is the consumer surface.
func writeInstanceInspectText(out io.Writer, doc *compat.InstanceInspect) {
	fmt.Fprintf(out, "Instance %s (recorded status %s)\n", doc.InstanceID, doc.RecordedStatus)
	if doc.Provider != nil {
		fmt.Fprintf(out, "  Provider: %s\n", *doc.Provider)
	} else {
		fmt.Fprintln(out, "  Provider: unknown")
	}
	if doc.ProviderInstanceID != nil {
		fmt.Fprintf(out, "  Provider instance: %s (recorded)\n", *doc.ProviderInstanceID)
	} else {
		fmt.Fprintln(out, "  Provider instance: not recorded")
	}
	fmt.Fprintf(out, "  Provider observation: %s/%s", doc.ProviderObservation.Source, doc.ProviderObservation.State)
	if doc.ProviderObservation.ProviderStatus != nil {
		fmt.Fprintf(out, " — %s", *doc.ProviderObservation.ProviderStatus)
	}
	if doc.ProviderObservation.Error != nil {
		fmt.Fprintf(out, " — error: %s", *doc.ProviderObservation.Error)
	}
	fmt.Fprintln(out)
	fmt.Fprintf(out, "  Endpoint: %s", doc.Endpoint.State)
	if doc.Endpoint.UnknownCause != nil {
		fmt.Fprintf(out, " — %s", *doc.Endpoint.UnknownCause)
	}
	if doc.Endpoint.Host != nil {
		fmt.Fprintf(out, " — %s@%s:%d (bound to %s)", *doc.Endpoint.User, *doc.Endpoint.Host, *doc.Endpoint.Port, *doc.Endpoint.BoundTo)
	}
	fmt.Fprintln(out)
	declared := doc.Budget.Declared
	fmt.Fprintf(out, "  Budget: max_time %s, max_spend %s, cost_per_hour %s; projects %s",
		instanceInspectCentsOrUnset(declared.MaxTimeSeconds, "s"),
		instanceInspectCentsOrUnset(declared.MaxSpendCents, " cents"),
		instanceInspectCentsOrUnset(declared.CostPerHourCents, " cents/hour"),
		instanceInspectProjectsLabel(doc.Budget.ProjectAttribution))
	if doc.Budget.RentalBudgetID != nil {
		fmt.Fprintf(out, "; rental budget scope %d", *doc.Budget.RentalBudgetID)
	}
	fmt.Fprintln(out)
	assessment := doc.Lifetime.Assessment
	fmt.Fprintf(out, "  Lifetime: %s", assessment.Category)
	if assessment.Anchor != nil {
		fmt.Fprintf(out, " (%s)", *assessment.Anchor)
	}
	if assessment.RemainingSeconds != nil {
		fmt.Fprintf(out, " — %d seconds remaining", *assessment.RemainingSeconds)
	}
	fmt.Fprintf(out, "; observed %d (%s)\n", doc.Lifetime.ObservedAtUnix, doc.Lifetime.ClockProvenance)
	if len(doc.Unknown) > 0 {
		fmt.Fprintf(out, "  Unknown (%d):\n", len(doc.Unknown))
		for _, u := range doc.Unknown {
			fmt.Fprintf(out, "    - %s: %s\n", u.Field, u.Cause)
		}
	}
	fmt.Fprintf(out, "  Basis: %s\n", assessment.Basis)
}

func instanceInspectProjectsLabel(attribution compat.InstanceInspectProjectAttribution) string {
	switch attribution.State {
	case compat.InstanceInspectProjectSingle:
		if len(attribution.Projects) == 1 {
			return attribution.Projects[0]
		}
		return "single"
	case compat.InstanceInspectProjectAmbiguous:
		return "ambiguous (" + strings.Join(attribution.Projects, ", ") + ")"
	default:
		return "unknown"
	}
}

func instanceInspectCentsOrUnset(v *int64, unit string) string {
	if v == nil {
		return "unset"
	}
	return fmt.Sprintf("%d%s", *v, unit)
}

func instanceInspectPositiveSeconds(v int) *int64 {
	if v <= 0 {
		return nil
	}
	converted := int64(v)
	return &converted
}

func instanceInspectPositiveCents(v int) *int64 {
	return instanceInspectPositiveSeconds(v)
}

func instanceInspectUnixSeconds(v *int64) int64 {
	if v == nil || *v <= 0 {
		return 0
	}
	return *v
}

func ptrInstanceInspect(s string) *string { return &s }
