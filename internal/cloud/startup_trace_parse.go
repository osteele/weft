package cloud

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// startup_trace_parse.go is the reader half of the weft-startup-trace/v1
// contract: a typed, validating parser plus the identity check the diagnose
// command applies before trusting a trace. Unsupported, malformed, and
// oversized traces are explicit errors — never silently treated as absence.

// StartupTraceHeader is the first line of a retained trace.
type StartupTraceHeader struct {
	LaunchID   int64
	Provider   string
	InstanceID string
	TraceID    string
}

// StartupTraceEvent is one checkpoint line.
type StartupTraceEvent struct {
	Timestamp     time.Time
	Step          string
	State         string // StartupTraceStateStart or StartupTraceStateEnd
	Retry         *int64
	ElapsedS      *int64
	ExitCode      *int64
	Failure       string // empty, or one of the StartupTraceFailure* categories
	StderrOmitted bool
}

// StartupTrace is a parsed, validated trace.
type StartupTrace struct {
	Header StartupTraceHeader
	Events []StartupTraceEvent
}

// raw line shapes: decode into maps first so unknown optional fields
// introduced by later writers do not break this reader, while required
// fields stay typed and validated.

// ParseStartupTrace decodes and validates a retained trace. It rejects empty
// input, input over StartupTraceMaxBytes, an unsupported schema, a missing or
// malformed header, and any malformed event line; the error names the line
// and the problem so the diagnose report can show an explicit diagnostic.
func ParseStartupTrace(data []byte) (*StartupTrace, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("startup trace is empty")
	}
	if len(data) > StartupTraceMaxBytes {
		return nil, fmt.Errorf("startup trace is oversized: %d bytes exceeds the %d-byte contract bound", len(data), StartupTraceMaxBytes)
	}
	lines := bytes.Split(data, []byte("\n"))
	// Tolerate a final line without a trailing newline, but not extra
	// blank lines in the middle.
	if n := len(lines); n > 0 && len(bytes.TrimSpace(lines[n-1])) == 0 {
		lines = lines[:n-1]
	}
	if len(lines) == 0 {
		return nil, fmt.Errorf("startup trace has no header")
	}
	if len(lines)-1 > startupTraceMaxRetainedEvents {
		return nil, fmt.Errorf("startup trace holds %d events, exceeding the %d-event contract bound", len(lines)-1, startupTraceMaxRetainedEvents)
	}

	header, err := parseStartupTraceHeader(lines[0])
	if err != nil {
		return nil, fmt.Errorf("startup trace line 1 (header): %w", err)
	}
	trace := &StartupTrace{Header: *header, Events: make([]StartupTraceEvent, 0, len(lines)-1)}
	for i, line := range lines[1:] {
		event, err := parseStartupTraceEvent(line)
		if err != nil {
			return nil, fmt.Errorf("startup trace line %d (event): %w", i+2, err)
		}
		trace.Events = append(trace.Events, *event)
	}
	return trace, nil
}

func parseStartupTraceHeader(line []byte) (*StartupTraceHeader, error) {
	var raw struct {
		Schema     string `json:"schema"`
		Kind       string `json:"kind"`
		LaunchID   *int64 `json:"launch_id"`
		Provider   string `json:"provider"`
		InstanceID string `json:"instance_id"`
		TraceID    string `json:"trace_id"`
	}
	if err := json.Unmarshal(line, &raw); err != nil {
		return nil, fmt.Errorf("malformed JSON: %v", err)
	}
	if raw.Schema != StartupTraceSchemaV1 {
		return nil, fmt.Errorf("unsupported schema %q (this reader understands %q)", raw.Schema, StartupTraceSchemaV1)
	}
	if raw.Kind != startupTraceKindHeader {
		return nil, fmt.Errorf("first line is kind %q, want %q", raw.Kind, startupTraceKindHeader)
	}
	if raw.LaunchID == nil || *raw.LaunchID <= 0 {
		return nil, fmt.Errorf("missing or invalid launch_id")
	}
	if err := validateStartupTraceIdentityField("provider", raw.Provider); err != nil {
		return nil, err
	}
	if err := validateStartupTraceIdentityField("instance_id", raw.InstanceID); err != nil {
		return nil, err
	}
	if err := validateStartupTraceIdentityField("trace_id", raw.TraceID); err != nil {
		return nil, err
	}
	return &StartupTraceHeader{
		LaunchID:   *raw.LaunchID,
		Provider:   raw.Provider,
		InstanceID: raw.InstanceID,
		TraceID:    raw.TraceID,
	}, nil
}

func parseStartupTraceEvent(line []byte) (*StartupTraceEvent, error) {
	if len(line) > StartupTraceMaxBytes {
		return nil, fmt.Errorf("event line exceeds the size bound")
	}
	var raw struct {
		Schema        string `json:"schema"`
		Kind          string `json:"kind"`
		Timestamp     string `json:"ts"`
		Step          string `json:"step"`
		State         string `json:"state"`
		Retry         *int64 `json:"retry"`
		ElapsedS      *int64 `json:"elapsed_s"`
		ExitCode      *int64 `json:"exit"`
		Failure       string `json:"failure"`
		StderrOmitted *bool  `json:"stderr_omitted"`
	}
	if err := json.Unmarshal(line, &raw); err != nil {
		return nil, fmt.Errorf("malformed JSON: %v", err)
	}
	if raw.Schema != StartupTraceSchemaV1 {
		return nil, fmt.Errorf("unsupported schema %q (this reader understands %q)", raw.Schema, StartupTraceSchemaV1)
	}
	if raw.Kind != startupTraceKindEvent {
		return nil, fmt.Errorf("line is kind %q, want %q", raw.Kind, startupTraceKindEvent)
	}
	ts, err := time.Parse(time.RFC3339, raw.Timestamp)
	if err != nil {
		return nil, fmt.Errorf("invalid timestamp %q", raw.Timestamp)
	}
	if err := validateStartupTraceStepToken(raw.Step); err != nil {
		return nil, err
	}
	if raw.State != StartupTraceStateStart && raw.State != StartupTraceStateEnd {
		return nil, fmt.Errorf("invalid state %q", raw.State)
	}
	for _, field := range [...]struct {
		name  string
		value *int64
	}{{"retry", raw.Retry}, {"elapsed_s", raw.ElapsedS}, {"exit", raw.ExitCode}} {
		if v := field.value; v != nil && (*v < 0 || *v > 1<<31) {
			return nil, fmt.Errorf("%s value %d out of range", field.name, *v)
		}
	}
	if raw.Failure != "" {
		valid := false
		for _, category := range startupTraceFailureCategories {
			if raw.Failure == category {
				valid = true
				break
			}
		}
		if !valid {
			return nil, fmt.Errorf("invalid failure category %q", raw.Failure)
		}
	}
	event := &StartupTraceEvent{
		Timestamp: ts.UTC(),
		Step:      raw.Step,
		State:     raw.State,
		Retry:     raw.Retry,
		ElapsedS:  raw.ElapsedS,
		ExitCode:  raw.ExitCode,
		Failure:   raw.Failure,
	}
	if raw.StderrOmitted != nil && *raw.StderrOmitted {
		event.StderrOmitted = true
	}
	return event, nil
}

// validateStartupTraceIdentityField enforces the safe character set the
// shell side requires before interpolating identity strings into JSON.
func validateStartupTraceIdentityField(name, value string) error {
	if value == "" {
		return fmt.Errorf("missing %s", name)
	}
	if len(value) > 128 {
		return fmt.Errorf("%s exceeds the 128-character bound", name)
	}
	if strings.IndexFunc(value, func(r rune) bool {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return false
		case r == '.', r == '_', r == ':', r == '-':
			return false
		}
		return true
	}) >= 0 {
		return fmt.Errorf("%s %q contains characters outside the contract set", name, value)
	}
	return nil
}

func validateStartupTraceStepToken(step string) error {
	if step == "" {
		return fmt.Errorf("missing step token")
	}
	if len(step) > 64 {
		return fmt.Errorf("step token exceeds the 64-character bound")
	}
	if strings.IndexFunc(step, func(r rune) bool {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			return false
		case r == '-', r == '_':
			return false
		}
		return true
	}) >= 0 {
		return fmt.Errorf("step token %q contains characters outside the contract set", step)
	}
	return nil
}

// ValidateStartupTraceIdentity checks the trace header against the launch
// the consumer asked about. A mismatch is an explanation, not a guess: the
// error names each field that disagrees so the report can say exactly why
// the trace cannot be attributed to this instance.
func ValidateStartupTraceIdentity(trace *StartupTrace, launchID int64, provider, providerInstanceID string) error {
	if trace == nil {
		return fmt.Errorf("no trace to validate")
	}
	var mismatches []string
	if trace.Header.LaunchID != launchID {
		mismatches = append(mismatches, fmt.Sprintf("launch_id %d in the trace header is not launch %d", trace.Header.LaunchID, launchID))
	}
	if provider != "" && trace.Header.Provider != provider {
		mismatches = append(mismatches, fmt.Sprintf("provider %q in the trace header is not %q", trace.Header.Provider, provider))
	}
	if providerInstanceID == "" {
		mismatches = append(mismatches, "the launch record has no provider instance ID to match against the trace header")
	} else if trace.Header.InstanceID != providerInstanceID {
		mismatches = append(mismatches, fmt.Sprintf("instance_id %q in the trace header is not this launch's provider instance %q", trace.Header.InstanceID, providerInstanceID))
	}
	if len(mismatches) > 0 {
		return fmt.Errorf("startup trace identity mismatch: %s", strings.Join(mismatches, "; "))
	}
	return nil
}
