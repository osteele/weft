package db

import (
	"encoding/json"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

type CLITiming struct {
	mu      sync.Mutex
	started time.Time
	spans   map[string]CLITimingSpan
	emitted bool
	command string
}
type CLITimingSpan struct {
	DurationNS int64  `json:"duration_ns,omitempty"`
	Count      uint64 `json:"count,omitempty"`
	Status     string `json:"status"`
	Inclusive  bool   `json:"inclusive"`
}
type cliTimingRecord struct {
	Kind    string                   `json:"kind"`
	Version int                      `json:"version"`
	Command string                   `json:"command,omitempty"`
	Unit    string                   `json:"duration_unit"`
	Total   int64                    `json:"total_duration_ns"`
	Spans   map[string]CLITimingSpan `json:"spans"`
}

var cliTimingActive atomic.Pointer[CLITiming]

// StartCLITiming installs/reset a process-local invocation recorder.
func StartCLITiming() *CLITiming {
	t := &CLITiming{started: time.Now(), spans: map[string]CLITimingSpan{"database_open": {Status: "not_executed"}, "database_open_read_only": {Status: "not_executed"}, "migration_gate": {Status: "not_executed"}, "migration_apply": {Status: "not_executed"}, "schema_version_verification": {Status: "not_executed"}, "schema_view_verification": {Status: "not_executed"}}}
	cliTimingActive.Store(t)
	return t
}
func currentCLITiming() *CLITiming { return cliTimingActive.Load() }

// CurrentCLITiming returns the active invocation recorder, if enabled.
func CurrentCLITiming() *CLITiming { return currentCLITiming() }

// ResetCLITiming disables the recorder.
func ResetCLITiming() { cliTimingActive.Store(nil) }

// Add records a measured monotonic scope; it is safe for concurrent phases.
func (t *CLITiming) Add(name string, d time.Duration, inclusive bool) {
	if t == nil {
		return
	}
	t.mu.Lock()
	span := t.spans[name]
	if span.Status != "measured" {
		span = CLITimingSpan{Status: "measured", Inclusive: inclusive}
	}
	span.DurationNS += d.Nanoseconds()
	span.Count++
	span.Inclusive = span.Inclusive || inclusive
	t.spans[name] = span
	t.mu.Unlock()
}
func (t *CLITiming) Mark(name, status string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.spans[name].Status != "measured" {
		t.spans[name] = CLITimingSpan{Status: status}
	}
	t.mu.Unlock()
}

// Begin returns a completion closure, doing no clock read when disabled.
var noOpCLITimingEnd = func() {}

func BeginCLITiming(name string, inclusive bool) func() {
	t := currentCLITiming()
	if t == nil {
		return noOpCLITimingEnd
	}
	start := time.Now()
	return func() { t.Add(name, time.Since(start), inclusive) }
}

// MarkCLITiming records a phase state if timing is active.
func MarkCLITiming(name, status string) {
	if t := currentCLITiming(); t != nil {
		t.Mark(name, status)
	}
}

// SetCommand records the resolved command path used by process-exit emission.
func (t *CLITiming) SetCommand(command string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.command = command
	t.mu.Unlock()
}

// Emit writes one versioned JSON timing record and resets recorder state.
func (t *CLITiming) Emit(w io.Writer, command string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.emitted {
		t.mu.Unlock()
		return
	}
	t.emitted = true
	spans := make(map[string]CLITimingSpan, len(t.spans))
	for name, span := range t.spans {
		spans[name] = span
	}
	if command == "" {
		command = t.command
	}
	r := cliTimingRecord{"weft.cli-timing", 1, command, "ns", time.Since(t.started).Nanoseconds(), spans}
	t.mu.Unlock()
	_ = json.NewEncoder(w).Encode(r)
	cliTimingActive.CompareAndSwap(t, nil)
}
