package cloud

import (
	"fmt"
	"strings"
	"testing"
)

const startupTraceTestHeader = `{"schema":"weft-startup-trace/v1","kind":"header","launch_id":42,"provider":"vastai","instance_id":"inst-77","trace_id":"01JTESTTRACE000000000000"}`

func startupTraceTestEvent(step, state string) string {
	return fmt.Sprintf(`{"schema":"weft-startup-trace/v1","kind":"event","ts":"2026-10-05T12:00:00Z","step":%q,"state":%q}`, step, state)
}

func TestParseStartupTraceValid(t *testing.T) {
	data := strings.Join([]string{
		startupTraceTestHeader,
		startupTraceTestEvent("apt-install", "start"),
		`{"schema":"weft-startup-trace/v1","kind":"event","ts":"2026-10-05T12:00:04Z","step":"apt-install","state":"end","retry":2,"elapsed_s":4,"exit":1,"failure":"transport","stderr_omitted":true}`,
		`{"schema":"weft-startup-trace/v1","kind":"event","ts":"2026-10-05T12:00:05Z","step":"bootstrap-exec","state":"start"}` + "\n",
	}, "\n")
	trace, err := ParseStartupTrace([]byte(data))
	if err != nil {
		t.Fatalf("ParseStartupTrace: %v", err)
	}
	if trace.Header.LaunchID != 42 || trace.Header.Provider != "vastai" ||
		trace.Header.InstanceID != "inst-77" || trace.Header.TraceID != "01JTESTTRACE000000000000" {
		t.Fatalf("wrong header: %+v", trace.Header)
	}
	if len(trace.Events) != 3 {
		t.Fatalf("events = %d, want 3", len(trace.Events))
	}
	end := trace.Events[1]
	if end.State != "end" || end.Retry == nil || *end.Retry != 2 ||
		end.ElapsedS == nil || *end.ElapsedS != 4 ||
		end.ExitCode == nil || *end.ExitCode != 1 ||
		end.Failure != "transport" || !end.StderrOmitted {
		t.Fatalf("wrong end event: %+v", end)
	}
	if start := trace.Events[0]; start.Retry != nil || start.ExitCode != nil || start.Failure != "" || start.StderrOmitted {
		t.Fatalf("optional fields must stay unset on a bare start event: %+v", start)
	}
}

func TestParseStartupTraceRejectsMalformedInput(t *testing.T) {
	longEvent := startupTraceTestEvent("apt-install", "start")
	for name, data := range map[string]string{
		"empty":                 "",
		"unsupported-schema":    `{"schema":"weft-startup-trace/v9","kind":"header","launch_id":42,"provider":"vastai","instance_id":"inst-77","trace_id":"abc"}`,
		"event-before-header":   startupTraceTestEvent("apt-install", "start"),
		"malformed-header":      `{"schema":"weft-startup-trace/v1","kind":"header",`,
		"malformed-event":       startupTraceTestHeader + "\n" + `{"schema":"weft-startup-trace/v1","kind":"event","ts":`,
		"event-schema-mismatch": startupTraceTestHeader + "\n" + `{"schema":"weft-startup-trace/v2","kind":"event","ts":"2026-10-05T12:00:00Z","step":"apt-install","state":"start"}`,
		"bad-state":             startupTraceTestHeader + "\n" + startupTraceTestEvent("apt-install", "middle"),
		"bad-failure-category":  startupTraceTestHeader + "\n" + `{"schema":"weft-startup-trace/v1","kind":"event","ts":"2026-10-05T12:00:00Z","step":"apt-install","state":"end","exit":1,"failure":"catastrophic"}`,
		"bad-step-token":        startupTraceTestHeader + "\n" + startupTraceTestEvent("apt install; rm -rf", "start"),
		"bad-timestamp":         startupTraceTestHeader + "\n" + `{"schema":"weft-startup-trace/v1","kind":"event","ts":"tuesday","step":"apt-install","state":"start"}`,
		"negative-retry":        startupTraceTestHeader + "\n" + `{"schema":"weft-startup-trace/v1","kind":"event","ts":"2026-10-05T12:00:00Z","step":"apt-install","state":"start","retry":-1}`,
		"missing-launch-id":     `{"schema":"weft-startup-trace/v1","kind":"header","provider":"vastai","instance_id":"inst-77","trace_id":"abc"}`,
		"unsafe-instance-id":    `{"schema":"weft-startup-trace/v1","kind":"header","launch_id":42,"provider":"vastai","instance_id":"inst\"77","trace_id":"abc"}`,
		"blank-line":            startupTraceTestHeader + "\n\n" + longEvent,
	} {
		t.Run(name, func(t *testing.T) {
			if trace, err := ParseStartupTrace([]byte(data)); err == nil {
				t.Fatalf("malformed trace parsed without error: %+v", trace)
			}
		})
	}
}

func TestParseStartupTraceRejectsOversized(t *testing.T) {
	// Over the byte bound.
	data := []byte(startupTraceTestHeader + "\n" + strings.Repeat(" ", StartupTraceMaxBytes))
	if _, err := ParseStartupTrace(data); err == nil || !strings.Contains(err.Error(), "oversized") {
		t.Fatalf("oversized trace: %v", err)
	}
	// Over the event-count bound with each line well-formed.
	var b strings.Builder
	b.WriteString(startupTraceTestHeader)
	for i := 0; i < startupTraceMaxRetainedEvents+1; i++ {
		b.WriteString("\n" + startupTraceTestEvent("apt-install", "start"))
	}
	if _, err := ParseStartupTrace([]byte(b.String())); err == nil || !strings.Contains(err.Error(), "event") {
		t.Fatalf("event-count overflow: %v", err)
	}
}

func TestParseStartupTraceToleratesMissingFinalNewline(t *testing.T) {
	data := startupTraceTestHeader + "\n" + startupTraceTestEvent("agent-start", "start")
	trace, err := ParseStartupTrace([]byte(data))
	if err != nil {
		t.Fatalf("ParseStartupTrace: %v", err)
	}
	if len(trace.Events) != 1 {
		t.Fatalf("events = %d, want 1", len(trace.Events))
	}
}

func TestValidateStartupTraceIdentity(t *testing.T) {
	trace, err := ParseStartupTrace([]byte(startupTraceTestHeader))
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateStartupTraceIdentity(trace, 42, "vastai", "inst-77"); err != nil {
		t.Fatalf("matching identity rejected: %v", err)
	}
	for name, tc := range map[string]struct {
		launchID   int64
		provider   string
		instanceID string
		want       string
	}{
		"wrong-launch":    {43, "vastai", "inst-77", "launch_id 42"},
		"wrong-provider":  {42, "runpod", "inst-77", `provider "vastai"`},
		"wrong-instance":  {42, "vastai", "inst-78", `instance_id "inst-77"`},
		"unknown-runtime": {42, "vastai", "", "no provider instance ID"},
	} {
		t.Run(name, func(t *testing.T) {
			err := ValidateStartupTraceIdentity(trace, tc.launchID, tc.provider, tc.instanceID)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("mismatch not explained: %v (want %q)", err, tc.want)
			}
			if !strings.Contains(err.Error(), "identity mismatch") {
				t.Fatalf("error does not name the mismatch: %v", err)
			}
		})
	}
}
