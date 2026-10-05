package cmd

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2upload"
)

func TestInstanceUploadFailuresStayWithTheirAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "echo done", "upload diagnosis")
	if err != nil {
		t.Fatal(err)
	}
	var instances, attempts [2]int64
	for i := range instances {
		instances[i], err = db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
		if err != nil {
			t.Fatal(err)
		}
		attempts[i], err = db.CreateAttempt(database, jobID, "", &instances[i], db.StatusRunning)
		if err != nil {
			t.Fatal(err)
		}
	}
	first := r2upload.FailureMarker{JobID: jobID, RunID: attempts[0], Reason: "first instance"}
	later := r2upload.FailureMarker{JobID: jobID, RunID: attempts[1], Reason: "later instance"}
	for _, tc := range []struct {
		name    string
		markers map[string]r2upload.FailureMarker
		want    bool
	}{
		{"both attempts", map[string]r2upload.FailureMarker{
			r2keys.JobAttemptUploadFailure(jobID, attempts[0]): first,
			r2keys.JobAttemptUploadFailure(jobID, attempts[1]): later,
		}, true},
		{"only later attempt", map[string]r2upload.FailureMarker{
			r2keys.JobAttemptUploadFailure(jobID, attempts[1]): later,
		}, false},
		{"legacy marker from later attempt", map[string]r2upload.FailureMarker{
			r2keys.JobAttemptUploadFailure(jobID, 0): later,
		}, false},
		{"attributed legacy marker", map[string]r2upload.FailureMarker{
			r2keys.JobAttemptUploadFailure(jobID, 0): first,
		}, true},
		{"unattributed legacy marker", map[string]r2upload.FailureMarker{
			r2keys.JobAttemptUploadFailure(jobID, 0): {Reason: "unknown attempt"},
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				marker, exists := tc.markers[strings.TrimPrefix(r.URL.Path, "/test/")]
				if !exists {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if r.Method != http.MethodHead {
					if err := json.NewEncoder(w).Encode(marker); err != nil {
						t.Error(err)
					}
				}
			}))
			defer server.Close()
			client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test", AccessKeyID: "test", SecretAccessKey: "test"})
			if err != nil {
				t.Fatal(err)
			}
			failures, err := fetchInstanceUploadFailures(context.Background(), database, client, instances[0], []*db.Job{{ID: jobID}})
			if err != nil {
				t.Fatal(err)
			}
			marker, exists := failures[jobID]
			if exists != tc.want || exists && (marker.RunID != first.RunID || marker.Reason != first.Reason) {
				t.Fatalf("wrong instance's upload failure: %+v; expected first instance marker: %v", failures, tc.want)
			}
		})
	}
}

func TestFormatTimelineOffset(t *testing.T) {
	tests := []struct {
		name     string
		base, ts int64
		want     string
	}{
		{"zero", 1000, 1000, "+0s"},
		{"one second", 1000, 1001, "+1s"},
		{"one minute two seconds", 1000, 1062, "+1m2s"},
		{"negative", 1000, 992, "-8s"},
		{"large", 1000, 1000 + 3600 + 120 + 5, "+1h2m5s"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := formatTimelineOffset(tt.base, tt.ts)
			if got != tt.want {
				t.Errorf("formatTimelineOffset(%d, %d) = %q, want %q", tt.base, tt.ts, got, tt.want)
			}
		})
	}
}

func TestFormatPhaseDurations(t *testing.T) {
	t.Run("nil", func(t *testing.T) {
		if got := formatPhaseDurations(nil); got != "" {
			t.Errorf("expected empty, got %q", got)
		}
	})

	t.Run("full", func(t *testing.T) {
		setupStart := int64(100)
		setupEnd := int64(230)
		runStart := int64(230)
		runEnd := int64(530)
		uploadStart := int64(535)
		uploadEnd := int64(547)
		timings := &db.JobPhaseTimings{
			SetupStart:  &setupStart,
			SetupEnd:    &setupEnd,
			RunStart:    &runStart,
			RunEnd:      &runEnd,
			UploadStart: &uploadStart,
			UploadEnd:   &uploadEnd,
		}
		got := formatPhaseDurations(timings)
		want := "setup 2m10s | run 5m0s | upload 12s"
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})

	t.Run("setup only", func(t *testing.T) {
		setupStart := int64(100)
		setupEnd := int64(160)
		timings := &db.JobPhaseTimings{
			SetupStart: &setupStart,
			SetupEnd:   &setupEnd,
		}
		got := formatPhaseDurations(timings)
		want := "setup 1m0s"
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})

	t.Run("no end times", func(t *testing.T) {
		setupStart := int64(100)
		timings := &db.JobPhaseTimings{
			SetupStart: &setupStart,
		}
		if got := formatPhaseDurations(timings); got != "" {
			t.Errorf("expected empty for missing end, got %q", got)
		}
	})
}

func TestReconcileInstanceDiagnoseLivePhase(t *testing.T) {
	jobs := []*db.Job{{ID: 4483, Status: db.StatusRunning}}
	tests := []struct {
		name  string
		phase string
		want  string
	}{
		{"empty", "", "running:4483"},
		{"ready", "ready", "running:4483"},
		{"setup", "setup:4483", "running:4483"},
		{"disk-full", campaign.PhaseDiskFull, campaign.PhaseDiskFull},
		{"grace", campaign.PhaseGrace, campaign.PhaseGrace},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := reconcileInstanceDiagnoseLivePhase(jobs, tt.phase)
			if got != tt.want {
				t.Fatalf("reconcileInstanceDiagnoseLivePhase(%q) = %q, want %q", tt.phase, got, tt.want)
			}
		})
	}
}

func TestFormatGPUMetrics(t *testing.T) {
	t.Run("nil", func(t *testing.T) {
		if got := formatGPUMetrics(nil); got != "" {
			t.Errorf("expected empty, got %q", got)
		}
	})

	t.Run("full", func(t *testing.T) {
		peakMem := 23040
		meanUtil := 95
		peakUtil := 100
		timings := &db.JobPhaseTimings{
			PeakGPUMemMiB: &peakMem,
			MeanGPUUtil:   &meanUtil,
			PeakGPUUtil:   &peakUtil,
		}
		got := formatGPUMetrics(timings)
		want := "peak mem 23040 MiB, mean util 95%, peak util 100%"
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})

	t.Run("partial", func(t *testing.T) {
		peakMem := 4096
		timings := &db.JobPhaseTimings{
			PeakGPUMemMiB: &peakMem,
		}
		got := formatGPUMetrics(timings)
		want := "peak mem 4096 MiB"
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})
}

// TestFormatSurvivalSectionReportsThresholdProvenance is the regression test
// for large sample counts being labeled adaptive even when the survival curve
// never crossed a cutoff and the configured default remained in force.
func TestFormatSurvivalSectionReportsThresholdProvenance(t *testing.T) {
	report := &instanceDiagnoseReport{
		Instance: &db.Launch{},
		BootstrapSurvival: &db.BootstrapSurvival{
			SampleSize: 40,
			Warn:       db.LearnedThreshold(5 * time.Minute),
			Terminate:  db.DefaultThreshold(20 * time.Minute),
		},
		SetupSurvival: &db.SetupSurvival{
			SampleSize: 249,
			Warn:       db.DefaultThreshold(15 * time.Minute),
			Terminate:  db.DefaultThreshold(25 * time.Minute),
		},
	}

	got := formatSurvivalSection(report)
	for _, want := range []string{
		"Bootstrap: n=40, warn after 5m0s (learned), terminate after 20m0s (default)",
		"Setup: n=249, warn after 15m0s (default), terminate after 25m0s (default)",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("survival section missing %q:\n%s", want, got)
		}
	}
}

func TestBuildTimeline(t *testing.T) {
	launchedAt := int64(1000)
	endedAt := int64(1900)
	wrapperStart := int64(1050)
	setupStart := int64(1055)
	setupEnd := int64(1200)
	runStart := int64(1200)
	runEnd := int64(1800)

	inst := &db.Launch{
		ID:                launchedAt,
		CreatedAt:         992,
		LaunchedAt:        &launchedAt,
		EndedAt:           &endedAt,
		Status:            db.LaunchStatusFailed,
		TerminationReason: db.TerminationReasonBootstrapTimeout,
	}

	jobs := []*db.Job{
		{ID: 42},
	}

	timings := map[int64]*db.JobPhaseTimings{
		42: {
			WrapperStart: &wrapperStart,
			SetupStart:   &setupStart,
			SetupEnd:     &setupEnd,
			RunStart:     &runStart,
			RunEnd:       &runEnd,
		},
	}

	events := []db.LifecycleEvent{
		{OccurredAt: 1900, EventKind: "reconcile.bootstrap_timeout", Detail: "bootstrap timeout"},
	}

	timeline := buildTimeline(inst, jobs, timings, events)

	if len(timeline) == 0 {
		t.Fatal("expected non-empty timeline")
	}

	// Verify ordering: timestamps should be non-decreasing.
	for i := 1; i < len(timeline); i++ {
		if timeline[i].Timestamp < timeline[i-1].Timestamp {
			t.Errorf("timeline not sorted: entry %d (%d) < entry %d (%d)",
				i, timeline[i].Timestamp, i-1, timeline[i-1].Timestamp)
		}
	}

	// First should be created, second launched.
	if timeline[0].Label != "created" {
		t.Errorf("first entry should be 'created', got %q", timeline[0].Label)
	}
	if timeline[1].Label != "launched" {
		t.Errorf("second entry should be 'launched', got %q", timeline[1].Label)
	}

	// Last should be ended.
	last := timeline[len(timeline)-1]
	if last.Timestamp != 1900 {
		t.Errorf("last entry timestamp = %d, want 1900", last.Timestamp)
	}
}

// Regression: the diagnose Upload line must surface the specific stall kind
// from the failure marker, not collapse every stall into the bare token.
func TestFormatInstanceDiagnoseReportUploadLineShowsStallKind(t *testing.T) {
	inst := &db.Launch{ID: 1, CreatedAt: 100, Status: db.LaunchStatusFailed}
	report := &instanceDiagnoseReport{
		Instance:     inst,
		Jobs:         []*db.Job{{ID: 42, Status: "failed"}},
		Outcomes:     map[int64]string{},
		PhaseTimings: map[int64]*db.JobPhaseTimings{},
		Diagnosis:    instanceDiagnosis{Summary: "upload stalled"},
		UploadFailures: map[int64]r2upload.FailureMarker{
			42: {
				Status:         r2upload.StatusStalled,
				KilledBy:       r2upload.KilledByStall,
				Kind:           r2upload.StallKindMidTransfer,
				Reason:         "no progress for 30s",
				BytesUploaded:  5,
				BytesTotal:     10,
				ElapsedSeconds: 31,
			},
		},
	}
	out := formatInstanceDiagnoseReport(report)
	if !strings.Contains(out, "truncated — stall: mid_transfer (no progress for 30s)") {
		t.Errorf("Upload line missing stall kind:\n%s", out)
	}
}

func TestCompareThreshold(t *testing.T) {
	tests := []struct {
		name      string
		elapsed   time.Duration
		warn      time.Duration
		terminate time.Duration
		contains  string
	}{
		{"within", 60 * time.Second, 5 * time.Minute, 10 * time.Minute, "within warn"},
		{"past warn", 400 * time.Second, 5 * time.Minute, 10 * time.Minute, "past warn"},
		{"at terminate", 10 * time.Minute, 5 * time.Minute, 10 * time.Minute, "at terminate"},
		{"exceeded", 700 * time.Second, 5 * time.Minute, 10 * time.Minute, "exceeded terminate"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := compareThreshold(tt.elapsed, tt.warn, tt.terminate)
			if !strings.Contains(got, tt.contains) {
				t.Errorf("compareThreshold(%s, %s, %s) = %q, want containing %q",
					tt.elapsed, tt.warn, tt.terminate, got, tt.contains)
			}
		})
	}
}

func TestJobDescription_CollapsesMultilineCommand(t *testing.T) {
	j := &db.Job{
		Command: "uv sync && \\\necho \"=== Download models ===\" && \\\nuv run python -c \"\nfrom transformers import AutoModel\n\"",
	}
	got := jobDescription(j)
	if strings.ContainsAny(got, "\n\r") {
		t.Fatalf("jobDescription leaked newlines: %q", got)
	}
	if strings.Contains(got, "  ") {
		t.Fatalf("jobDescription should collapse whitespace runs: %q", got)
	}
}

func TestJobDescription_UsesDescriptionWhenNoCommand(t *testing.T) {
	j := &db.Job{Description: "line1\nline2"}
	got := jobDescription(j)
	if strings.ContainsAny(got, "\n\r") {
		t.Fatalf("jobDescription leaked newlines: %q", got)
	}
	if got != "line1 line2" {
		t.Fatalf("jobDescription = %q, want %q", got, "line1 line2")
	}
}

// TestFormatBootstrapSection_NoProbeResolvesHedge: with no probe and no
// stages, the R2 evidence alone cannot say whether the script never ran or
// the container could not reach R2. The in-container verdict resolves it, and
// an unknown verdict must leave the original hedge intact.
func TestFormatBootstrapSection_NoProbeResolvesHedge(t *testing.T) {
	tests := []struct {
		name         string
		verification cloud.OnStartVerification
		wantContains string
	}{
		{
			name:         "confirmed missing names the provider",
			verification: cloud.OnStartConfirmedMissing,
			wantContains: "the provider never installed the OnStart script",
		},
		{
			name:         "confirmed installed points at the network",
			verification: cloud.OnStartConfirmedInstalled,
			wantContains: "could not reach R2",
		},
		{
			name:         "unknown keeps the hedge",
			verification: cloud.OnStartVerificationUnknown,
			wantContains: "probably never executed OnStart, or had no outbound network",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := formatBootstrapSection(bootstrapSectionReport("", "", tt.verification))
			if !strings.Contains(got, tt.wantContains) {
				t.Errorf("formatBootstrapSection() = %q, want it to contain %q", got, tt.wantContains)
			}
		})
	}
}

// TestFormatBootstrapSection_VerdictIgnoredWhenProbeLanded: once the probe is
// present the ambiguity the verdict resolves does not exist, so the verdict
// must not leak into a section describing a different failure mode.
func TestFormatBootstrapSection_VerdictIgnoredWhenProbeLanded(t *testing.T) {
	got := formatBootstrapSection(bootstrapSectionReport("", "2026-08-18T15:00:00Z", cloud.OnStartConfirmedMissing))
	if strings.Contains(got, "never installed") {
		t.Errorf("verdict leaked into the probe-present branch: %q", got)
	}
}

// bootstrapSectionReport builds the minimum report formatBootstrapSection
// reads: a launched instance plus the R2-derived markers.
func bootstrapSectionReport(stage, probe string, verification cloud.OnStartVerification) *instanceDiagnoseReport {
	launchedAt := int64(1)
	return &instanceDiagnoseReport{
		Instance:                  &db.Launch{LaunchedAt: &launchedAt},
		BootstrapStage:            stage,
		OnStartProbe:              probe,
		OnStartScriptVerification: verification,
	}
}

// TestShouldVerifyOnStartScript pins the gates that keep a provider API call
// and an SSH round trip out of the report path. Each must be able to veto on
// its own: an unconfirmed probe absence (the observer's R2 may be the thing
// that failed), a stage marker already in hand (the verdict would be
// discarded unread), a provider whose bootstrap does not arrive as an OnStart
// script, a terminal instance, and an instance still inside the grace period.
func TestShouldVerifyOnStartScript(t *testing.T) {
	old := time.Now().Add(-time.Hour).Unix()
	fresh := time.Now().Add(-30 * time.Second).Unix()
	base := func() *db.Launch {
		return &db.Launch{Provider: "vastai", Status: db.LaunchStatusRunning, LaunchedAt: &old}
	}
	tests := []struct {
		name                 string
		inst                 *db.Launch
		bootstrapStage       string
		probeConfirmedAbsent bool
		want                 bool
	}{
		{"confirmed absent on a live vast.ai instance", base(), "", true, true},
		{"probe absence not confirmed", base(), "", false, false},
		{"stage marker landed", base(), "downloading", true, false},
		{"provider has no OnStart script", &db.Launch{Provider: "runpod", Status: db.LaunchStatusRunning, LaunchedAt: &old}, "", true, false},
		{"terminal instance cannot answer", &db.Launch{Provider: "vastai", Status: db.LaunchStatusFailed, LaunchedAt: &old}, "", true, false},
		{"never launched", &db.Launch{Provider: "vastai", Status: db.LaunchStatusRunning}, "", true, false},
		{"inside the grace period", &db.Launch{Provider: "vastai", Status: db.LaunchStatusRunning, LaunchedAt: &fresh}, "", true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldVerifyOnStartScript(tt.inst, tt.bootstrapStage, tt.probeConfirmedAbsent, time.Now()); got != tt.want {
				t.Errorf("shouldVerifyOnStartScript() = %v, want %v", got, tt.want)
			}
		})
	}
}
