package cmd

import (
	"fmt"
	"strings"

	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

// parseDuplicateRunRiskFlag validates `weft run --duplicate-run-risk`. An
// omitted flag returns "" (no per-job override). A flag that is given must be
// accept or avoid; anything else, including an empty value, is a usage error
// at submit time rather than a policy silently resolved later.
func parseDuplicateRunRiskFlag(cmd *cobra.Command, raw string) (db.JobDuplicateRunRisk, error) {
	changed := cmd != nil && cmd.Flags().Changed("duplicate-run-risk")
	if !changed && strings.TrimSpace(raw) == "" {
		return "", nil
	}
	policy, err := db.ParseJobDuplicateRunRisk(raw)
	if err != nil {
		return "", usageError{err: fmt.Errorf("--%w", err)}
	}
	return policy, nil
}

// jobDuplicateRunRiskInfoLine describes a job's effective duplicate-run-risk
// policy for `weft info` when the job carries its own override, and returns
// "" otherwise (the global setting applies and is not repeated per job).
func jobDuplicateRunRiskInfoLine(job *db.Job) string {
	value, set, valid := job.DuplicateRunRiskOverride()
	switch {
	case !set:
		return ""
	case !valid && job.MetadataUnreadable():
		return "avoid (job metadata unreadable; treated as avoid)"
	case !valid:
		return fmt.Sprintf("avoid (stored job value %q is not accept or avoid; treated as avoid)", string(value))
	}
	return fmt.Sprintf("%s (set on this job; overrides [autopilot] duplicate_run_risk)", value)
}
