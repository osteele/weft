package terminal

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/util"
)

// Base layouts for CLI human time output. They are marker-free; FormatCLITime
// appends the zone suffix.
const (
	cliStartedLayout  = "01/02 15:04"
	cliKilledAtLayout = "2006-01-02 15:04:05"
)

// columnDef defines a displayable column for job list output.
type columnDef struct {
	key        string
	title      string // header label for table/TSV
	jsonKey    string // JSON object key (empty = same as key)
	width      int    // default width for table mode
	alignRight bool
	value      func(*db.Job) string
	// jsonValue returns a typed value for JSON output.
	// If nil, the string from value() is used.
	jsonValue func(*db.Job) any
}

func (c columnDef) effectiveJSONKey() string {
	if c.jsonKey != "" {
		return c.jsonKey
	}
	return c.key
}

// allColumnDefs returns all available column definitions. The cli flag
// selects the CLI time presentation (configurable location with a zone
// suffix) for the human `started`/`killed_at` values; the local presentation
// is shared with the interactive TUI and the post-TUI exit summaries and
// always renders local time. JSON values are UTC RFC3339 on both surfaces.
func allColumnDefs(cli bool) []columnDef {
	started := columnDef{
		key: "started", title: "TIME", width: 11,
		value:     func(job *db.Job) string { return formatJobListTime(job) },
		jsonValue: cliJobListJSONTime,
	}
	killedAt := columnDef{
		key: "killed_at", title: "KILLED_AT", width: 20,
		value: func(job *db.Job) string {
			if job.KilledAt == nil {
				return ""
			}
			return time.Unix(*job.KilledAt, 0).Format(time.RFC3339)
		},
		jsonValue: func(job *db.Job) any {
			if job.KilledAt == nil {
				return nil
			}
			return time.Unix(*job.KilledAt, 0).UTC().Format(time.RFC3339)
		},
	}
	if cli {
		started.value = func(job *db.Job) string {
			return util.FormatCLIUnixTimeOr(jobListDisplayTime(job), cliStartedLayout, "-")
		}
		killedAt.value = func(job *db.Job) string {
			if job.KilledAt == nil {
				return ""
			}
			return util.FormatCLITime(time.Unix(*job.KilledAt, 0), cliKilledAtLayout)
		}
	}
	return []columnDef{
		{
			key: "check", title: "", width: 2,
			value: func(job *db.Job) string {
				if job.HasTag(db.ProcessedTag) {
					return "✓"
				}
				return " "
			},
		},
		{
			key: "id", title: "ID", width: 6, alignRight: true,
			value:     func(job *db.Job) string { return ids.FormatJobID(job.ID) },
			jsonValue: func(job *db.Job) any { return job.ID },
		},
		{
			key: "job_id", title: "JOB_ID", width: 8,
			value:     func(job *db.Job) string { return ids.FormatJobID(job.ID) },
			jsonValue: func(job *db.Job) any { return ids.FormatJobID(job.ID) },
		},
		{
			key: "attempt_id", title: "ATTEMPT_ID", width: 12,
			value: func(job *db.Job) string {
				if job.AttemptExecution == nil {
					return ""
				}
				return fmt.Sprint(job.AttemptExecution.AttemptID)
			},
			jsonValue: func(job *db.Job) any {
				if job.AttemptExecution == nil {
					return nil
				}
				return job.AttemptExecution.AttemptID
			},
		},
		{
			key: "execution_host", title: "EXECUTION_HOST", width: 16,
			value: func(job *db.Job) string {
				if job.AttemptExecution == nil || job.AttemptExecution.ExecutionHost == nil {
					return ""
				}
				return *job.AttemptExecution.ExecutionHost
			},
			jsonValue: func(job *db.Job) any {
				if job.AttemptExecution == nil {
					return nil
				}
				return job.AttemptExecution.ExecutionHost
			},
		},
		{
			key: "start_time", title: "START_TIME", width: 12,
			value: func(job *db.Job) string {
				if job.AttemptExecution == nil || job.AttemptExecution.StartTime == nil {
					return ""
				}
				return fmt.Sprint(*job.AttemptExecution.StartTime)
			},
			jsonValue: func(job *db.Job) any {
				if job.AttemptExecution == nil {
					return nil
				}
				return job.AttemptExecution.StartTime
			},
		},
		{
			key: "end_time", title: "END_TIME", width: 12,
			value: func(job *db.Job) string {
				if job.AttemptExecution == nil || job.AttemptExecution.EndTime == nil {
					return ""
				}
				return fmt.Sprint(*job.AttemptExecution.EndTime)
			},
			jsonValue: func(job *db.Job) any {
				if job.AttemptExecution == nil {
					return nil
				}
				return job.AttemptExecution.EndTime
			},
		},
		{
			key: "host", title: "HOST", width: 12,
			value: func(job *db.Job) string { return formatJobListHost(job) },
		},
		{
			key: "status", title: "STATUS", width: 14,
			value: func(job *db.Job) string { return formatJobListStatus(job) },
		},
		{
			key: "status_code", title: "STATUS_CODE", width: 14,
			value: func(job *db.Job) string { return job.EffectiveStatus() },
		},
		started,
		{
			key: "project", title: "PROJECT", width: 0, // computed from data
			value: func(job *db.Job) string { return formatJobListProject(job) },
		},
		{
			key: "project_root", title: "PROJECT_ROOT", width: 0,
			value: func(job *db.Job) string { return job.ProjectRoot },
			jsonValue: func(job *db.Job) any {
				if job.ProjectRoot == "" {
					return nil
				}
				return job.ProjectRoot
			},
		},
		{
			key: "dir", title: "DIR", width: 14,
			value: func(job *db.Job) string { return job.DirectoryTailDisplay() },
		},
		{
			key: "description", title: "DESCRIPTION", width: 0, // fills remaining space
			value: func(job *db.Job) string { return job.EffectiveDescription() },
		},
		{
			key: "command", title: "COMMAND", width: 0,
			value: func(job *db.Job) string { return job.EffectiveCommand() },
		},
		{
			key: "exit_code", title: "EXIT", jsonKey: "exit_code", width: 6, alignRight: true,
			value: func(job *db.Job) string {
				if job.ExitCode == nil {
					return ""
				}
				return fmt.Sprintf("%d", *job.ExitCode)
			},
			jsonValue: func(job *db.Job) any {
				if job.ExitCode == nil {
					return nil
				}
				return *job.ExitCode
			},
		},
		{
			key: "duration", title: "DURATION", width: 10,
			value: func(job *db.Job) string {
				if job.EndTime == nil || job.StartTime <= 0 {
					return ""
				}
				return db.FormatDuration(*job.EndTime - job.StartTime)
			},
		},
		{
			key: "priority", title: "PRI", width: 3,
			value: func(job *db.Job) string {
				if job.Priority <= 0 {
					return ""
				}
				return fmt.Sprintf("%d", job.Priority)
			},
			jsonValue: func(job *db.Job) any {
				if job.Priority <= 0 {
					return nil
				}
				return job.Priority
			},
		},
		{
			key: "tags", title: "TAGS", width: 20,
			value: func(job *db.Job) string {
				return strings.Join(job.DisplayTags(), ",")
			},
		},
		{
			// Opaque client key/value attributes recorded at submission
			// (--attr KEY=VALUE). Weft stores, filters, and displays them and
			// never attaches behaviour to any key. JSON output always emits
			// an object, {} when the job has none.
			key: "attributes", title: "ATTRIBUTES", width: 20,
			value: func(job *db.Job) string {
				return formatJobAttributes(job)
			},
			jsonValue: func(job *db.Job) any {
				if job == nil || job.Metadata == nil || len(job.Metadata.Attributes) == 0 {
					return map[string]string{}
				}
				return job.Metadata.Attributes
			},
		},
		{
			key: "gpu", title: "GPU", width: 10,
			value: func(job *db.Job) string {
				if dev := job.GPUDevice(); dev != "" {
					return dev
				}
				return job.GPUClass
			},
		},
		{
			// The submitting agent session, as the opaque string weft stored at
			// `weft run` time. Empty means the submission was not attributable
			// to a session; consumers bucket those separately rather than
			// treating the absence as an error.
			key: "submitter_session", title: "SESSION", width: 12,
			value: func(job *db.Job) string { return job.SubmitterSession },
		},
		{
			key: "kill_actor", title: "KILL_ACTOR", width: 16,
			value: func(job *db.Job) string { return job.KillActor },
		},
		{
			key: "kill_reason", title: "KILL_REASON", width: 24,
			value: func(job *db.Job) string { return job.KillReason },
		},
		killedAt,
	}
}

// formatJobAttributes renders a job's attributes as sorted key=value pairs
// for the text table/TSV column; JSON output uses the structured object.
func formatJobAttributes(job *db.Job) string {
	if job == nil || job.Metadata == nil || len(job.Metadata.Attributes) == 0 {
		return ""
	}
	keys := make([]string, 0, len(job.Metadata.Attributes))
	for key := range job.Metadata.Attributes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	pairs := make([]string, 0, len(keys))
	for _, key := range keys {
		pairs = append(pairs, key+"="+job.Metadata.Attributes[key])
	}
	return strings.Join(pairs, ",")
}

// cliJobListJSONTime renders the started JSON value as UTC RFC3339 with a
// literal Z, independent of the configured CLI location. It is the recorded
// actual start, never the human TIME column's terminal time, and null when no
// start was recorded.
func cliJobListJSONTime(job *db.Job) any {
	t := jobListStartedTime(job)
	if t <= 0 {
		return nil
	}
	return time.Unix(t, 0).UTC().Format(time.RFC3339)
}

// columnDefMap returns a map of key -> columnDef for quick lookup.
func columnDefMap(cli bool) map[string]columnDef {
	m := make(map[string]columnDef)
	for _, c := range allColumnDefs(cli) {
		m[c.key] = c
	}
	return m
}

// defaultTableColumnKeys returns the column keys used in the default table
// layout at the widest terminal width (>= 96).
var defaultTableColumnKeys = []string{"check", "id", "priority", "host", "status", "started", "project", "description"}

// defaultJSONColumnKeys returns the column keys used in JSON output by default.
var defaultJSONColumnKeys = []string{"id", "job_id", "host", "status", "status_code", "started", "project", "dir", "description", "command", "exit_code", "duration", "tags", "attributes", "gpu", "submitter_session", "kill_actor", "kill_reason", "killed_at", "attempt_id", "execution_host", "start_time", "end_time"}

// defaultTSVColumnKeys returns the column keys used in TSV output by default
// (same as the wide table but without the checkmark column).
var defaultTSVColumnKeys = []string{"id", "host", "status", "started", "project", "description"}

// resolveColumns validates and resolves column names to columnDefs using the
// CLI presentation (this is the JSON/TSV path; table rendering selects its own
// surface's defs). If keys is nil or empty, defaultKeys is used.
func resolveColumns(keys []string, defaultKeys []string) ([]columnDef, error) {
	if len(keys) == 0 {
		keys = defaultKeys
	}
	m := columnDefMap(true)
	cols := make([]columnDef, 0, len(keys))
	for _, k := range keys {
		c, ok := m[k]
		if !ok {
			valid := make([]string, 0, len(m))
			for _, cd := range allColumnDefs(true) {
				valid = append(valid, cd.key)
			}
			return nil, fmt.Errorf("unknown column %q (valid: %s)", k, strings.Join(valid, ", "))
		}
		cols = append(cols, c)
	}
	return cols, nil
}
