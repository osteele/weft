package orchestration

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/placementintent"
)

// PlacementDecision is the three-valued outcome of the move-time placement
// gate. The zero value is not a decision and is never Admit. Callers must not
// convert PlacementUnknown into PlacementAdmit or PlacementRefuse: unknown is
// an operational wait under the original admission policy.
type PlacementDecision string

const (
	PlacementAdmit   PlacementDecision = "admit"
	PlacementRefuse  PlacementDecision = "refuse"
	PlacementUnknown PlacementDecision = "unknown"
)

// placementStatusUnknown is the phrase every Unknown reason carries so that
// operators and callers can tell an operational wait from a refusal.
const placementStatusUnknown = "status unknown"

// ErrPlacementGateNotApplicable reports that the job carries no host placement
// intent. Absent intent means no pool authority: an ordinary --host remains a
// hard pin and this gate grants nothing. No collaborator is called.
var ErrPlacementGateNotApplicable = errors.New("placement gate not applicable: job has no host placement intent")

// PlacementGateResult is the composed gate outcome. Every Refuse or Unknown
// result carries at least one reason; every Unknown reason contains
// "status unknown". ValidUntil and RequestSHA256 are set only for Admit:
// ValidUntil is the consumer proof's expiry, which placementintent.Qualify
// bounds by the SDK proof's expiry, and RequestSHA256 is the digest the SDK
// reported and the consumer echoed.
type PlacementGateResult struct {
	Decision      PlacementDecision
	Host          string
	Reasons       []string
	ValidUntil    time.Time
	RequestSHA256 string
}

// PlacementPolicy is Weft's current host policy for one candidate host.
type PlacementPolicy struct {
	// Known is true only when the cordon state comes from fresh or cached
	// authoritative policy. False means the host's policy state is unknown.
	Known bool

	// Cordoned and CordonReason report the persisted cordon state.
	Cordoned     bool
	CordonReason string

	// Constraints is the verdict of every original Weft resource, source,
	// capability, affinity and budget constraint for this job on this host.
	Constraints       PlacementDecision
	ConstraintReasons []string
}

// PlacementPolicyLookup returns current host policy for a candidate host. It
// must read persisted (fresh or cached) authoritative state only and must not
// collect SSH metrics or run any qualification probe: the gate calls it before
// any probe so that cordoned and unknown hosts are skipped without contact.
//
// Collaborator wired by Main from existing code: db.IsInventoryExecutionTargetCordoned
// for cordon state (whose missing-row result must be mapped to Known=false,
// because it reports "not cordoned" for a host without a row) and the existing
// placement eligibility evaluation for the original constraints.
type PlacementPolicyLookup func(ctx context.Context, host string) (PlacementPolicy, error)

// PlacementQualifier obtains the current bound SDK and consumer admissions for
// the original job on a candidate host. Production implementation:
// placementintent.Qualify, which runs both native producers' read-only
// qualify commands. It reports an SDK or consumer refusal, an unavailable
// producer and a malformed response all as an error, so the gate treats every
// error as Unknown (an operational hold), never as an admit.
type PlacementQualifier func(ctx context.Context, intent *placementintent.Intent, jobID, command, host string) (*placementintent.Qualification, error)

// DefaultPlacementQualifier is the production PlacementQualifier.
var DefaultPlacementQualifier PlacementQualifier = placementintent.Qualify

// PlacementRecheckResult is the destination-admission recheck verdict.
type PlacementRecheckResult struct {
	Decision PlacementDecision
	Reasons  []string
}

// PlacementRecheck rechecks current source generation and context and the
// target cordon at destination admission, after the qualification was
// obtained. It must not hold a SQLite transaction across SSH. Admit means the
// source generation/context still match binding and the host is still
// admissible; a changed generation or context must not be reported as Admit.
//
// Collaborator wired by Main: it needs the source-generation authority owned
// by the source-retirement / protocol-7 writers plus the cordon read above.
type PlacementRecheck func(ctx context.Context, binding placementintent.Binding, host string) (PlacementRecheckResult, error)

// PlacementGateInput carries everything the move-time gate needs.
type PlacementGateInput struct {
	// Intent is the immutable original host placement intent. Nil means no
	// pool authority (ErrPlacementGateNotApplicable).
	Intent *placementintent.Intent

	// JobID is the original job's display ID (wjN).
	JobID string

	// Command is the job's retained command; qualification refuses it when
	// its digest differs from the intent's.
	Command string

	// Host is the candidate host.
	Host string

	// Now is the evaluation time used for proof freshness.
	Now time.Time

	// Policy, Qualify and Recheck are the collaborators, called in that
	// order and only while every earlier step admits.
	Policy  PlacementPolicyLookup
	Qualify PlacementQualifier
	Recheck PlacementRecheck
}

// EvaluatePlacementGate composes the move-time placement decision for one
// candidate host: current host policy before any probe, the SDK and consumer
// qualification of the exact original request, then a recheck of the source
// generation and target cordon at destination admission. Only a result with
// Decision == PlacementAdmit authorizes a destination; callers must treat
// Refuse and Unknown as not admitted (Unknown as an operational wait).
//
// A job with no host placement intent yields ErrPlacementGateNotApplicable and
// calls nothing: an explicit --host pin is never widened into a pool.
func EvaluatePlacementGate(ctx context.Context, in PlacementGateInput) (PlacementGateResult, error) {
	host := strings.TrimSpace(in.Host)
	if in.Intent == nil {
		return PlacementGateResult{Host: host}, ErrPlacementGateNotApplicable
	}
	if err := validatePlacementGateInput(in, host); err != nil {
		return placementUnknown(host, "placement gate input", []string{err.Error()}), err
	}

	// Step 1: immutable candidate set and current host policy, before any
	// SSH metrics or qualification probe.
	if !in.Intent.Allows(host) {
		return placementRefuse(host, fmt.Sprintf("host %s is not in the original placement intent candidates", host), nil), nil
	}
	policy, err := in.Policy(ctx, host)
	if err != nil {
		return placementUnknown(host, "host "+host+" policy", []string{err.Error()}), nil
	}
	if result, ok := placementPolicyVerdict(host, policy); !ok {
		return result, nil
	}

	// Steps 2-4: SDK and consumer qualification of the exact original request.
	proof, err := in.Qualify(ctx, in.Intent, in.JobID, in.Command, host)
	if err != nil {
		return placementUnknown(host, "sdk and consumer placement qualification", []string{err.Error()}), nil
	}
	if proof == nil {
		return placementUnknown(host, "sdk and consumer placement qualification", []string{"no admission proof returned"}), nil
	}
	if err := proof.CurrentFor(in.Intent, in.JobID, host, in.Now); err != nil {
		return placementUnknown(host, "placement admission proof", []string{err.Error()}), nil
	}

	// Step 5: recheck current source generation/context and target cordon at
	// destination admission.
	recheck, err := in.Recheck(ctx, proof.Binding, host)
	if err != nil {
		return placementUnknown(host, "destination admission recheck", []string{err.Error()}), nil
	}
	switch recheck.Decision {
	case PlacementAdmit:
	case PlacementRefuse:
		return placementRefuse(host, "destination admission recheck refused host "+host, recheck.Reasons), nil
	default:
		return placementUnknown(host, "destination admission recheck", recheck.Reasons), nil
	}

	reasons := []string{fmt.Sprintf("sdk and consumer %s admitted host %s for %s", in.Intent.Consumer, host, in.JobID)}
	reasons = append(reasons, prefixPlacementReasons("recheck", recheck.Reasons)...)
	return PlacementGateResult{
		Decision:      PlacementAdmit,
		Host:          host,
		Reasons:       reasons,
		ValidUntil:    proof.ValidUntil,
		RequestSHA256: proof.RequestSHA256,
	}, nil
}

func validatePlacementGateInput(in PlacementGateInput, host string) error {
	if err := in.Intent.Validate(); err != nil {
		return fmt.Errorf("invalid host placement intent: %w", err)
	}
	if strings.TrimSpace(in.JobID) == "" {
		return fmt.Errorf("original job id is required")
	}
	if host == "" {
		return fmt.Errorf("candidate host is required")
	}
	if in.Now.IsZero() {
		return fmt.Errorf("evaluation time is required")
	}
	if in.Policy == nil || in.Qualify == nil || in.Recheck == nil {
		return fmt.Errorf("policy, qualify and recheck collaborators are required")
	}
	bound := in.Intent.SDKRequest.Binding.JobID
	if bound != "" && bound != in.JobID {
		return fmt.Errorf("sdk binding job id %s does not match original job %s", bound, in.JobID)
	}
	return nil
}

// placementPolicyVerdict returns ok=true only when the host's policy is known,
// it is not cordoned and every original constraint passes.
func placementPolicyVerdict(host string, policy PlacementPolicy) (PlacementGateResult, bool) {
	if !policy.Known {
		return placementUnknown(host, "host "+host+" policy", []string{"no fresh or cached authoritative host policy"}), false
	}
	if policy.Cordoned {
		reason := "host " + host + " is cordoned"
		if strings.TrimSpace(policy.CordonReason) != "" {
			reason += ": " + policy.CordonReason
		}
		return placementRefuse(host, reason, nil), false
	}
	switch policy.Constraints {
	case PlacementAdmit:
		return PlacementGateResult{}, true
	case PlacementRefuse:
		return placementRefuse(host, "host "+host+" fails original placement constraints", policy.ConstraintReasons), false
	default:
		return placementUnknown(host, "host "+host+" original placement constraint", policy.ConstraintReasons), false
	}
}

// placementUnknown builds an Unknown result whose every reason contains
// "status unknown".
func placementUnknown(host, subject string, details []string) PlacementGateResult {
	reasons := make([]string, 0, len(details)+1)
	for _, detail := range details {
		detail = strings.TrimSpace(detail)
		if detail == "" {
			continue
		}
		reasons = append(reasons, subject+" "+placementStatusUnknown+": "+detail)
	}
	if len(reasons) == 0 {
		reasons = append(reasons, subject+" "+placementStatusUnknown)
	}
	return PlacementGateResult{Decision: PlacementUnknown, Host: host, Reasons: reasons}
}

// placementRefuse builds a Refuse result with the summary first, followed by
// any component reasons.
func placementRefuse(host, summary string, details []string) PlacementGateResult {
	reasons := []string{summary}
	for _, detail := range details {
		detail = strings.TrimSpace(detail)
		if detail != "" {
			reasons = append(reasons, detail)
		}
	}
	return PlacementGateResult{Decision: PlacementRefuse, Host: host, Reasons: reasons}
}

func prefixPlacementReasons(prefix string, reasons []string) []string {
	out := make([]string, 0, len(reasons))
	for _, reason := range reasons {
		reason = strings.TrimSpace(reason)
		if reason != "" {
			out = append(out, prefix+": "+reason)
		}
	}
	return out
}
