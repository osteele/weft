package cmd

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// The consumer distinguishes an absent selected trace from an absent pointer,
// which leaves retained trace presence unknown. Malformed or oversized traces
// are explicit diagnostics. Identity mismatches are explained rather than
// silently attributed.

func traceFixtureClient(t *testing.T, handler http.HandlerFunc) *r2.Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test", AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

const diagnoseValidTrace = `{"schema":"weft-startup-trace/v1","kind":"header","launch_id":42,"provider":"vastai","instance_id":"inst-77","trace_id":"TID1"}
{"schema":"weft-startup-trace/v1","kind":"event","ts":"2026-10-05T12:00:00Z","step":"bootstrap-fetch","state":"start","retry":1}
{"schema":"weft-startup-trace/v1","kind":"event","ts":"2026-10-05T12:00:02Z","step":"bootstrap-fetch","state":"end","retry":1,"elapsed_s":2,"exit":1,"failure":"transport","stderr_omitted":true}
`

// mapTraceHandler serves R2 objects from a map; missing keys 404, keys in
// failKeys return 500.
func mapTraceHandler(objects map[string]string, failKeys map[string]bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/test/")
		if failKeys[key] {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		body, ok := objects[key]
		if !ok {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `<Error><Code>NoSuchKey</Code><Message>missing object</Message></Error>`)
			return
		}
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, body)
	}
}

func diagnoseTraceInstance() *db.Launch {
	return &db.Launch{ID: 42, Provider: "vastai", ProviderInstanceID: "inst-77"}
}

func TestFetchInstanceStartupTraceOutcomes(t *testing.T) {
	traceKey := r2keys.InstanceStartupTrace(42, "TID1")
	pointerKey := r2keys.InstanceStartupTracePointer(42)
	for name, tc := range map[string]struct {
		objects    map[string]string
		failKeys   map[string]bool
		wantStatus string
		wantDetail string
	}{
		"pointer-404": {
			objects:    map[string]string{traceKey: diagnoseValidTrace},
			wantStatus: "unavailable",
			wantDetail: "presence unknown",
		},
		"pointer-error": {
			objects:    map[string]string{},
			failKeys:   map[string]bool{pointerKey: true},
			wantStatus: "unavailable",
			wantDetail: "unknown",
		},
		"trace-404": {
			objects:    map[string]string{pointerKey: traceKey},
			wantStatus: "absent",
			wantDetail: "no retained trace",
		},
		"trace-error": {
			objects:    map[string]string{pointerKey: traceKey},
			failKeys:   map[string]bool{traceKey: true},
			wantStatus: "unavailable",
			wantDetail: "unknown",
		},
		"malformed": {
			objects:    map[string]string{pointerKey: traceKey, traceKey: "not json"},
			wantStatus: "invalid",
			wantDetail: "malformed",
		},
		"unsupported-schema": {
			objects:    map[string]string{pointerKey: traceKey, traceKey: `{"schema":"weft-startup-trace/v9","kind":"header","launch_id":42,"provider":"vastai","instance_id":"inst-77","trace_id":"TID1"}`},
			wantStatus: "invalid",
			wantDetail: "unsupported schema",
		},
		"oversized": {
			objects:    map[string]string{pointerKey: traceKey, traceKey: strings.Repeat("x", cloud.StartupTraceMaxBytes+1)},
			wantStatus: "invalid",
			wantDetail: "oversized",
		},
		"identity-mismatch": {
			objects:    map[string]string{pointerKey: traceKey, traceKey: `{"schema":"weft-startup-trace/v1","kind":"header","launch_id":43,"provider":"vastai","instance_id":"inst-77","trace_id":"TID1"}`},
			wantStatus: "mismatch",
			wantDetail: "launch_id 43",
		},
		"wrong-attempt": {
			objects:    map[string]string{pointerKey: traceKey, traceKey: strings.ReplaceAll(diagnoseValidTrace, "TID1", "TID2")},
			wantStatus: "mismatch",
			wantDetail: "trace ID",
		},
		"pointer-outside-launch": {
			objects:    map[string]string{pointerKey: r2keys.InstanceStartupTrace(43, "TID1")},
			wantStatus: "invalid",
			wantDetail: "this launch",
		},
		"ok": {
			objects:    map[string]string{pointerKey: traceKey, traceKey: diagnoseValidTrace},
			wantStatus: "ok",
		},
	} {
		t.Run(name, func(t *testing.T) {
			client := traceFixtureClient(t, mapTraceHandler(tc.objects, tc.failKeys))
			got := fetchInstanceStartupTrace(client, diagnoseTraceInstance())
			if got.Status != tc.wantStatus {
				t.Fatalf("status = %q, want %q (detail %q)", got.Status, tc.wantStatus, got.Detail)
			}
			if tc.wantDetail != "" && !strings.Contains(got.Detail, tc.wantDetail) {
				t.Fatalf("detail %q missing %q", got.Detail, tc.wantDetail)
			}
			// A fetch error must never be classified as absence.
			if tc.failKeys != nil && got.Status == "absent" {
				t.Fatalf("fetch error silently classified as absence")
			}
		})
	}
}
