package ops

import (
	"fmt"

	"github.com/osteele/weft/internal/db"
)

// duplicateRunRiskSource names which setting decided a job's policy.
type duplicateRunRiskSource string

const (
	duplicateRunRiskFromJob    duplicateRunRiskSource = "job"
	duplicateRunRiskFromGlobal duplicateRunRiskSource = "global"
)

// duplicateRunRiskDecision is one job's effective duplicate-run-risk policy
// for a drain of an unobservable host.
type duplicateRunRiskDecision struct {
	avoid  bool
	source duplicateRunRiskSource
	// why completes "the job may already be running there and ..." in the
	// placement reason of a job the policy keeps in place.
	why string
}

// globalDuplicateRunRisk evaluates the global policy at most once per drain,
// and only when some job has no override of its own: a drain whose jobs all
// carry their own policy never reads the configuration.
type globalDuplicateRunRisk struct {
	read  func() bool
	known bool
	avoid bool
}

func (g *globalDuplicateRunRisk) value() bool {
	if !g.known {
		g.avoid = g.read()
		g.known = true
	}
	return g.avoid
}

// resolveDuplicateRunRisk returns the job's effective policy: its own
// override when it has one, otherwise the global setting. An override that is
// set but cannot be read as accept or avoid — an invalid stored value, or job
// metadata that cannot be decoded — is avoid: Weft does not take the action
// that can run a job twice on the strength of a setting it could not read.
func resolveDuplicateRunRisk(job *db.Job, global *globalDuplicateRunRisk) duplicateRunRiskDecision {
	value, set, valid := job.DuplicateRunRiskOverride()
	switch {
	case set && !valid && job.MetadataUnreadable():
		return duplicateRunRiskDecision{avoid: true, source: duplicateRunRiskFromJob,
			why: "its job metadata cannot be read, so its own duplicate-run-risk is unknown and is treated as avoid (job setting)"}
	case set && !valid:
		return duplicateRunRiskDecision{avoid: true, source: duplicateRunRiskFromJob,
			why: fmt.Sprintf("its stored duplicate-run-risk %q is not accept or avoid, so it is treated as avoid (job setting)", string(value))}
	case set:
		return duplicateRunRiskDecision{avoid: value == db.JobDuplicateRunRiskAvoid, source: duplicateRunRiskFromJob,
			why: "its own duplicate-run-risk is avoid (job setting, which overrides the global duplicate_run_risk)"}
	}
	return duplicateRunRiskDecision{avoid: global.value(), source: duplicateRunRiskFromGlobal,
		why: "duplicate_run_risk is avoid (global [autopilot] setting; the job sets no duplicate-run-risk of its own)"}
}
