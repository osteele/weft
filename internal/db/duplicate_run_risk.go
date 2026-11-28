package db

import (
	"encoding/json"
	"fmt"
	"strings"
)

// JobDuplicateRunRisk is a job's own duplicate-run-risk policy, set at
// submission with `weft run --duplicate-run-risk` or the PEP 723
// `[tool.weft] duplicate-run-risk` key. It overrides the global
// `[autopilot] duplicate_run_risk` setting for that job only: it decides
// whether an automatic drain of an unobservable host (the source-sync wedge
// drain and the unreachable-host cordon) may return the job to the unplaced
// pool when it may already have been dispatched there. Empty means the job
// carries no override and the global setting applies.
//
// Unlike opaque client attributes, this is a typed behavioural field of the
// job's metadata; it lives in the existing job_metadata JSON column, so it
// needs no schema migration.
type JobDuplicateRunRisk string

const (
	// JobDuplicateRunRiskAccept prefers running over waiting for this job.
	JobDuplicateRunRiskAccept JobDuplicateRunRisk = "accept"
	// JobDuplicateRunRiskAvoid prefers waiting over a duplicate for this job.
	JobDuplicateRunRiskAvoid JobDuplicateRunRisk = "avoid"
)

// ParseJobDuplicateRunRisk validates a submitted per-job value and returns
// its canonical form. Case and surrounding space are ignored. Every value
// other than accept or avoid, including an empty one, is an error: a job
// either states its policy or omits the key.
func ParseJobDuplicateRunRisk(raw string) (JobDuplicateRunRisk, error) {
	switch v := JobDuplicateRunRisk(strings.ToLower(strings.TrimSpace(raw))); v {
	case JobDuplicateRunRiskAccept, JobDuplicateRunRiskAvoid:
		return v, nil
	}
	return "", fmt.Errorf("duplicate-run-risk must be %q or %q; got %q", JobDuplicateRunRiskAccept, JobDuplicateRunRiskAvoid, raw)
}

// UnmarshalJSON keeps a stored value that is not a JSON string rather than
// failing the whole job metadata decode, which would silently drop every
// other metadata field and the override with it. The raw text is kept so the
// value still reads as set but invalid, which resolves as avoid.
func (r *JobDuplicateRunRisk) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		*r = JobDuplicateRunRisk(strings.TrimSpace(string(data)))
		return nil
	}
	*r = JobDuplicateRunRisk(s)
	return nil
}

// DuplicateRunRiskOverride reports the job's own duplicate-run-risk policy.
// set is false when the job carries no override, and the global setting
// applies. When set is true and valid is false, the stored override (or the
// job metadata that would hold it) cannot be read as accept or avoid; callers
// must treat the job as avoid. value is the canonical policy when valid, and
// the stored text otherwise (empty when the metadata itself is unreadable).
func (j *Job) DuplicateRunRiskOverride() (value JobDuplicateRunRisk, set, valid bool) {
	if j == nil {
		return "", false, false
	}
	if j.metadataUnreadable {
		return "", true, false
	}
	if j.Metadata == nil || j.Metadata.DuplicateRunRisk == "" {
		return "", false, false
	}
	stored := j.Metadata.DuplicateRunRisk
	switch canonical := JobDuplicateRunRisk(strings.ToLower(strings.TrimSpace(string(stored)))); canonical {
	case JobDuplicateRunRiskAccept, JobDuplicateRunRiskAvoid:
		return canonical, true, true
	}
	return stored, true, false
}

// MetadataUnreadable reports that the job's stored metadata could not be
// decoded, so none of its per-job settings are known.
func (j *Job) MetadataUnreadable() bool {
	return j != nil && j.metadataUnreadable
}
