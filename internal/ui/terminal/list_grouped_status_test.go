package terminal

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/jobview"
)

func TestRenderJobListGroupedStatusPlainSectionsAndOrder(t *testing.T) {
	launchID := int64(44)
	jobs := []*db.Job{
		{ID: 1, Status: db.StatusRunning, Host: "cool30", Project: "proj", Description: "run a"},
		{ID: 2, Status: db.StatusStarting, Host: "cool30", Project: "proj", Description: "run b"},
		{ID: 3, Status: db.StatusQueued, Host: "cool30", Project: "proj", Description: "queue"},
		{ID: 12, Status: db.StatusUnresolved, Host: "cool30", Project: "proj", Description: "outcome unknown"},
		{ID: 10, Status: db.StatusPendingPlacement, Host: "", Project: "proj", Description: "needs placement"},
		{ID: 11, Status: db.StatusQueued, Host: "", Project: "proj", Description: "still unplaced"},
		{ID: 4, Status: db.StatusCompleted, ExitCode: testIntPtr(0), Host: "cool30", Project: "proj", Description: "ok"},
		{ID: 5, Status: db.StatusFailed, Host: "cool30", Project: "proj", Description: "failed"},
		{ID: 6, Status: db.StatusDead, Host: "cool30", Project: "proj", Description: "dead"},
		{ID: 7, Status: db.StatusCompleted, ExitCode: testIntPtr(2), Host: "cool30", Project: "proj", Description: "bad exit"},
		{ID: 8, Status: db.StatusKilled, Host: "cool30", Project: "proj", Description: "killed"},
		{ID: 9, Status: db.StatusCanceled, Host: db.LaunchHost(launchID), LaunchID: &launchID, Project: "proj", Description: "canceled"},
	}

	out := renderJobListGroupedStatusPlain(jobs, 0)

	wantOrder := []string{
		"Running (2)",
		"Unresolved (1)",
		"Queued (1)",
		"Unplaced (2)",
		"Completed (1)",
		"Failed (3)",
		"Killed/Canceled (2)",
	}
	if strings.Contains(out, "Launching") {
		t.Fatalf("did not expect Launching section for pending-placement job with no launch, got:\n%s", out)
	}
	last := -1
	for _, marker := range wantOrder {
		idx := strings.Index(out, marker)
		if idx < 0 {
			t.Fatalf("missing section marker %q in output:\n%s", marker, out)
		}
		if idx <= last {
			t.Fatalf("section %q out of order in output:\n%s", marker, out)
		}
		last = idx
	}

	if !strings.Contains(out, "⌂ wj12  proj  outcome unknown") {
		t.Fatalf("missing unresolved line in output:\n%s", out)
	}
	if !strings.Contains(out, "⌂ wj4  proj  ok") {
		t.Fatalf("missing completion line in output:\n%s", out)
	}
	if !strings.Contains(out, "⌂ wj7  proj  bad exit  completed (exit 2)") {
		t.Fatalf("missing failed-completed line in output:\n%s", out)
	}
	if !strings.Contains(out, "  wj9  proj  canceled  canceled") {
		t.Fatalf("missing rental canceled line in output:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainWrapsBlockedRunRateReason(t *testing.T) {
	reason := "run-rate target exceeded: target $4.00/hr, current $0.69/hr + requested $4.57/hr = $5.26/hr (headroom $3.31/hr, job needs $4.57/hr)"
	jobs := []*db.Job{{
		ID:                 3362,
		Status:             db.StatusQueued,
		Host:               "",
		Project:            "llm-performance-models",
		Description:        "TP de-risk pilot: Qwen3-30B-A3B + opt",
		QueueBlockedReason: reason,
		CreatedAt:          1,
	}}

	out := stripANSI(renderJobListGroupedStatusPlainWithOptions(jobs, 80, groupedStatusRenderOptions{
		now: time.Unix(10_000, 0),
	}))

	if !strings.Contains(out, "requested $4.57/hr") {
		t.Fatalf("blocked reason did not show requested amount:\n%s", out)
	}
	if !strings.Contains(out, "job needs $4.57/hr") {
		t.Fatalf("blocked reason did not show per-job amount:\n%s", out)
	}
	for _, line := range strings.Split(strings.TrimRight(out, "\n"), "\n") {
		if strings.Contains(line, "blocked:") && strings.Contains(line, "…") {
			t.Fatalf("blocked header should wrap instead of clipping:\n%s", out)
		}
	}
}

func TestRenderJobListGroupedStatusPlain_UnplacedShowsOrphanedLatestEvent(t *testing.T) {
	jobs := []*db.Job{{
		ID:          4426,
		Status:      db.StatusQueued,
		Project:     "adaptive-escalation",
		Description: "moved job",
		CreatedAt:   1_000,
		PlacementReasons: []string{
			"cloud instance 5067 failed (phase_stall)",
		},
	}}

	out := stripANSI(renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		attemptOutcomeByJob: map[int64]db.AttemptOutcomeEvent{
			4426: {JobID: 4426, Outcome: db.AttemptOutcomeOrphaned, AtUnix: 9_400},
		},
		now: time.Unix(10_000, 0),
	}))
	if !strings.Contains(out, "orphaned 10m ago") {
		t.Fatalf("expected orphaned latest event, got:\n%s", out)
	}
	if strings.Contains(out, "retry pending") {
		t.Fatalf("orphaned event should override retry pending, got:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainNone(t *testing.T) {
	out := renderJobListGroupedStatusPlain(nil, 0)
	if out != "None\n" {
		t.Fatalf("output = %q, want %q", out, "None\n")
	}
}

func TestGroupedStatusPlacementMarkerInterruptibleRental(t *testing.T) {
	glyph, jobID := groupedStatusPlacementMarker(&db.Job{
		ID:     123,
		Host:   db.LaunchHost(44),
		Tags:   []string{db.TagInterruptible},
		Status: db.StatusRunning,
	})

	if got := stripANSI(glyph + " " + jobID); got != "☁ wj123" {
		t.Fatalf("marker = %q, want cloud interruptible marker", got)
	}
}

func TestGroupedStatusPlacementMarkerInventoryStylesOnlyGlyph(t *testing.T) {
	glyph, jobID := groupedStatusPlacementMarker(&db.Job{
		ID:     4331,
		Host:   "cool30",
		Status: db.StatusCompleted,
	})

	if stripANSI(glyph) != "⌂" {
		t.Fatalf("glyph = %q, want inventory home marker", glyph)
	}
	if jobID != "wj4331" {
		t.Fatalf("job id = %q, want unstyled wj4331", jobID)
	}
}

func TestRenderJobListGroupedStatusPlainAt_ShowsProgressAndTiming(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(99)
	jobs := []*db.Job{
		{
			ID:        42,
			Status:    db.StatusRunning,
			LaunchID:  &launchID,
			Project:   "proj",
			StartTime: 4_400,
			CreatedAt: 4_300,
			QueuedAt:  4_350,
			Command:   "python train.py",
		},
		{
			ID:          43,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "queued",
			CreatedAt:   4_000,
			QueuedAt:    4_200,
		},
		{
			ID:          44,
			Status:      db.StatusCompleted,
			Project:     "proj",
			Description: "done",
			CreatedAt:   3_200,
			EndTime:     testInt64Ptr(4_940),
			ExitCode:    testIntPtr(0),
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, map[int64]*db.LaunchLiveState{
		launchID: {LaunchID: launchID, JobProgressID: 42, JobProgressPct: 75},
	}, nil, nil, nil, nil, now)

	for _, want := range []string{
		"  wj42  proj  train.py  running 75% · ETA ~57m (20m–2h53) · started 10m ago",
		"  wj43  proj  queued  created 16m ago",
		"  wj44  proj  done  1m ago",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in output:\n%s", want, out)
		}
	}
}

func TestRenderJobListGroupedStatusPlainAt_RunningWithoutProgressDoesNotDuplicateRunningLabel(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(77)
	jobs := []*db.Job{
		{
			ID:        99,
			Status:    db.StatusRunning,
			LaunchID:  &launchID,
			Project:   "proj",
			StartTime: 4_400,
			Command:   "python worker.py",
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	want := "  wj99  proj  worker.py"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
	if !strings.Contains(out, "started 10m ago") {
		t.Fatalf("missing started timing in output:\n%s", out)
	}
	if strings.Contains(out, " running · ") {
		t.Fatalf("unexpected duplicate running label in output:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_RunningDayScaleTimingShowsDayAndHour(t *testing.T) {
	now := time.Unix(200_000, 0)
	jobs := []*db.Job{
		{
			ID:          199,
			Status:      db.StatusRunning,
			Host:        "cool30",
			Project:     "proj",
			Description: "long runner",
			StartTime:   now.Unix() - (42 * 3600), // 1d18h
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	want := "started 1d18h ago"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_CompletionsFallbackToPlacedWhenEndMissing(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:          53,
			Status:      db.StatusCompleted,
			Project:     "proj",
			Description: "legacy completion",
			QueuedAt:    4_700,
			ExitCode:    testIntPtr(0),
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	want := "  wj53  proj  legacy completion  placed 5m ago"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_FailuresUseEndTime(t *testing.T) {
	now := time.Unix(5_000, 0)
	end := int64(4_940)
	jobs := []*db.Job{
		{
			ID:          54,
			Status:      db.StatusFailed,
			Project:     "proj",
			Description: "failed run",
			QueuedAt:    4_000,
			EndTime:     &end,
		},
		{
			ID:          55,
			Status:      db.StatusCompleted,
			Project:     "proj",
			Description: "bad exit",
			QueuedAt:    4_000,
			EndTime:     &end,
			ExitCode:    testIntPtr(2),
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	for _, want := range []string{
		"  wj54  proj  failed run  1m ago",
		"  wj55  proj  bad exit  1m ago · completed (exit 2)",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in output:\n%s", want, out)
		}
	}
}

func TestRenderJobListGroupedStatusPlainAt_FailuresFallbackToPlacedWhenEndMissing(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:          56,
			Status:      db.StatusFailed,
			Project:     "proj",
			Description: "legacy failure",
			QueuedAt:    4_700,
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	want := "  wj56  proj  legacy failure  placed 5m ago"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_QueuedUsesHydratedPlacementTime(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(44)
	jobs := []*db.Job{
		{
			ID:          1693,
			Status:      db.StatusQueued,
			LaunchID:    &launchID,
			Project:     "proj",
			Description: "restored move",
			QueuedAt:    4_900,
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, map[int64]int64{1693: 4_000}, nil, now)
	want := "  wj1693  proj  restored move  placed 16m ago"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_ShowsBlockedReason(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:                 50,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        "waiting",
			QueuedAt:           4_700,
			QueueBlockedReason: "first retry budget exceeded: elapsed 1h2m >= limit 45m",
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	lineWant := "    wj50  proj  waiting  created 5m ago"
	if !strings.Contains(out, lineWant) {
		t.Fatalf("missing %q in output:\n%s", lineWant, out)
	}
	blockedWant := "  blocked: first retry budget exceeded: elapsed 1h2m >= limit 45m — 1 job"
	if !strings.Contains(out, blockedWant) {
		t.Fatalf("missing %q in output:\n%s", blockedWant, out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_UsesPersistedPlacementReason(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:          1986,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "needs placement",
			CreatedAt:   4_400,
			PlacementReasons: []string{
				"planner: older reason",
				"planner: no offers from providers for gpu=A100 vram>=82GB disk>=50GB reliability>=0.85",
			},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	blockedWant := "  blocked: planner: no offers from providers for gpu=A100 vram>=82GB disk>=50GB reliability>=0.85"
	if !strings.Contains(out, blockedWant) {
		t.Fatalf("missing %q in output:\n%s", blockedWant, out)
	}
	if strings.Contains(out, "older reason") {
		t.Fatalf("used stale placement reason in output:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_RendersPlacementPendingAsAutopilotWait(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:               2583,
			Status:           db.StatusQueued,
			Project:          "semantic-composition",
			Description:      "EXP-050",
			CreatedAt:        4_400,
			PlacementReasons: []string{"placement pending"},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	waitingWant := "  waiting: autopilot"
	if !strings.Contains(out, waitingWant) {
		t.Fatalf("missing %q in output:\n%s", waitingWant, out)
	}
	if strings.Contains(out, "placement pending") {
		t.Fatalf("raw placement pending sentinel rendered:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_RetryableOfferUnavailableIsWaiting(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:          3392,
			Status:      db.StatusQueued,
			Project:     "progressive-weight-streaming",
			Description: "EXP-003",
			CreatedAt:   4_400,
			PlacementReasons: []string{
				"offer unavailable: pod create --gpu-id: There are no longer any instances available with the requested specifications. Please refresh and try again.; could not reuse running instances: wi4094 RTX 4060 Ti 16GB: GPU memory insufficient: job=24GB instance=16GB",
			},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	waitingWant := "  waiting: offer unavailable: pod create --gpu-id: requested instance type is no longer available; Weft will retry with fresh offers"
	if !strings.Contains(out, waitingWant) {
		t.Fatalf("missing %q in output:\n%s", waitingWant, out)
	}
	for _, unwanted := range []string{"blocked: offer unavailable", "Please refresh", "again.;", "could not reuse running instances"} {
		if strings.Contains(out, unwanted) {
			t.Fatalf("unexpected %q in output:\n%s", unwanted, out)
		}
	}
}

func TestBuildGroupedStatusRows_PlacementPendingSchedulerStates(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{ID: 2583, Status: db.StatusQueued, Project: "p", Description: "x", CreatedAt: 4_400, PlacementReasons: []string{"placement pending"}},
	}
	render := func(opts groupedStatusRenderOptions) string {
		opts.now = now
		rows := buildGroupedStatusRowsWithOptions(jobs, 0, opts)
		var b strings.Builder
		for _, r := range rows {
			b.WriteString(stripANSI(r.text) + "\n")
		}
		return b.String()
	}

	if out := render(groupedStatusRenderOptions{daemonStopped: true}); !strings.Contains(out, "waiting: autopilot not running") {
		t.Fatalf("stopped daemon should render not-running wait, got:\n%s", out)
	}
	if out := render(groupedStatusRenderOptions{autopilotPaused: true}); !strings.Contains(out, "waiting: autopilot paused") {
		t.Fatalf("paused autopilot should render paused wait, got:\n%s", out)
	}
	if out := render(groupedStatusRenderOptions{autopilotActive: true, autopilotPassStartedAtUnix: 4_950}); !strings.Contains(out, "waiting: autopilot placing jobs") {
		t.Fatalf("active autopilot should render placing wait, got:\n%s", out)
	}
	if out := render(groupedStatusRenderOptions{autopilotActive: true, autopilotPassStartedAtUnix: 4_500}); !strings.Contains(out, "waiting: autopilot delayed 8m") {
		t.Fatalf("long active autopilot pass should render delayed wait, got:\n%s", out)
	}
	if out := render(groupedStatusRenderOptions{autopilotActive: true, autopilotPassStartedAtUnix: 4_000}); !strings.Contains(out, "waiting: autopilot") {
		t.Fatalf("pass started before job should render autopilot wait, got:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_RendersInventoryHandoffAsWaiting(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:               2584,
			Status:           db.StatusQueued,
			Project:          "inventory",
			Description:      "await host",
			CreatedAt:        4_400,
			PlacementReasons: []string{"inventory-tagged: waiting for on-prem host"},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	waitingWant := "  waiting: inventory-tagged: waiting for on-prem host"
	if !strings.Contains(out, waitingWant) {
		t.Fatalf("missing %q in output:\n%s", waitingWant, out)
	}
	if strings.Contains(out, "blocked: inventory-tagged: waiting for on-prem host") {
		t.Fatalf("inventory handoff rendered as blocked:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_HidesOnPremOnlyPlacementReasonForRentalEligibleJob(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:          1997,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "needs placement",
			CreatedAt:   4_400,
			PlacementReasons: []string{
				"no local host matched gpu-class=nvidia, gpu-mem>=8GB",
				"3 hosts: host is opt-in only (specify with --host)",
			},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if strings.Contains(out, "blocked:") {
		t.Fatalf("unexpected blocked reason for rental-eligible job:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_DoesNotFallBackToOlderPersistedPlacementReason(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:          1997,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "needs placement",
			CreatedAt:   4_400,
			PlacementReasons: []string{
				"planner: no offers from providers for gpu=A100 vram>=82GB disk>=50GB",
				"3 hosts: host is opt-in only (specify with --host)",
			},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if strings.Contains(out, "blocked:") {
		t.Fatalf("unexpected fallback to stale blocked reason:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_HidesStaleReuseFailureForPlacedQueuedJob(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(3022)
	jobs := []*db.Job{
		{
			ID:          2031,
			Status:      db.StatusQueued,
			LaunchID:    &launchID,
			Project:     "contour-pareto",
			Description: "EXP-110 HMC-marginalized hyperparameter search",
			QueuedAt:    4_900,
			PlacementReasons: []string{
				"reuse instance wi3022 failed: claim job wj2031 for instance wi3022: set launch_id for job wj2031: job 2031: job already claimed by another launch",
			},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if strings.Contains(out, "blocked:") {
		t.Fatalf("unexpected stale reuse blocker for placed queued job:\n%s", out)
	}
	if !strings.Contains(out, "Queued (1)") {
		t.Fatalf("missing queued section:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_HidesUnplacedResetPlacementReason(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:          2006,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "needs relaunch",
			CreatedAt:   4_400,
			PlacementReasons: []string{
				"cloud instance 2968 unavailable; job reset to unplaced queue",
			},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if strings.Contains(out, "blocked:") {
		t.Fatalf("unexpected blocked reason for unplaced reset:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_HidesFailedCloudResetPlacementReason(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:          2025,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "needs relaunch",
			CreatedAt:   4_400,
			PlacementReasons: []string{
				"cloud instance 3025 failed (infra_failure)",
			},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if strings.Contains(out, "blocked:") {
		t.Fatalf("unexpected blocked reason for failed cloud reset:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_HidesReplanResetPlacementReason(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:               2026,
			Status:           db.StatusQueued,
			Project:          "proj",
			Description:      "needs replan",
			CreatedAt:        4_400,
			PlacementReasons: []string{"replan requested; previous rental placement canceled"},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if strings.Contains(out, "blocked:") || strings.Contains(out, "waiting:") {
		t.Fatalf("unexpected reason header for replan reset:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_UsesActionableReasonAfterFailedCloudReset(t *testing.T) {
	now := time.Unix(5_000, 0)
	actionable := "planner: no offers from providers for gpu=A100 vram>=82GB"
	jobs := []*db.Job{
		{
			ID:          2028,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "needs placement",
			CreatedAt:   4_400,
			PlacementReasons: []string{
				"cloud instance 3025 failed (infra_failure)",
				actionable,
			},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	blockedWant := "  blocked: " + actionable
	if !strings.Contains(out, blockedWant) {
		t.Fatalf("missing %q in output:\n%s", blockedWant, out)
	}
	if strings.Contains(out, "cloud instance 3025 failed") {
		t.Fatalf("unexpected failed cloud reset reason:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_SourceSyncInFlightIsWaiting(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:                 2030,
			Status:             db.StatusQueued,
			Host:               "cool30",
			Project:            "proj",
			Description:        "waiting on source sync",
			CreatedAt:          4_400,
			QueueBlockedReason: "source sync already in flight",
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if !strings.Contains(out, "  waiting: source sync already in flight — 1 job\n") {
		t.Fatalf("missing waiting source-sync header:\n%s", out)
	}
	if strings.Contains(out, "  blocked: source sync already in flight") {
		t.Fatalf("source sync in flight rendered as blocked:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_SourceSyncFailureIsWaiting(t *testing.T) {
	now := time.Unix(5_000, 0)
	reason := "[21s ago, retry #2] source sync failed: rsync to cool30:~/code/research/project timed out"
	jobs := []*db.Job{
		{
			ID:                 2031,
			Status:             db.StatusQueued,
			Host:               "cool30",
			Project:            "proj",
			Description:        "waiting on source sync",
			CreatedAt:          4_400,
			QueueBlockedReason: reason,
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if !strings.Contains(out, "  waiting: "+reason+" — 1 job\n") {
		t.Fatalf("missing waiting source-sync failure header:\n%s", out)
	}
	if strings.Contains(out, "  blocked: "+reason) {
		t.Fatalf("source sync failure rendered as blocked:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_ShowsOnPremOnlyPlacementReasonForInventoryJob(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:          1997,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "needs placement",
			CreatedAt:   4_400,
			Tags:        []string{db.TagInventory},
			PlacementReasons: []string{
				"no local host matched gpu-class=nvidia, gpu-mem>=8GB",
				"3 hosts: host is opt-in only (specify with --host)",
			},
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	blockedWant := "  blocked: 3 hosts: host is opt-in only (specify with --host)"
	if !strings.Contains(out, blockedWant) {
		t.Fatalf("missing %q in output:\n%s", blockedWant, out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_GroupsUnplacedByBlockedReason(t *testing.T) {
	now := time.Unix(5_000, 0)
	reasonAmpere := "planner: no offers from providers for gpu=AMPERE+ vram>=26GB reliability>=0.95"
	reasonNvidia := "planner: no offers from providers for gpu=NVIDIA vram>=26GB reliability>=0.95"
	reason3090 := "planner: no offers from providers for gpu=3090 vram>=20GB reliability>=0.95"
	end := int64(4_820)
	mk := func(id int64, desc, reason string) *db.Job {
		return &db.Job{
			ID:                 id,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        desc,
			QueuedAt:           4_000,
			EndTime:            &end,
			QueueBlockedReason: reason,
		}
	}
	jobs := []*db.Job{
		mk(1394, "role-encoding-injection EXP-050", reasonAmpere),
		mk(1392, "role-encoding-injection EXP-049", reasonAmpere),
		mk(1388, "head-type-ontology EXP-163", reasonNvidia),
		mk(1387, "structural-probes EXP-084 baseline", reason3090),
		mk(1386, "structural-probes EXP-084 anonymized", reason3090),
		mk(1383, "structural-probes EXP-085 c-command", reason3090),
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)

	// Subheaders present with correct counts, in first-seen order.
	ampereHead := "  blocked: " + reasonAmpere + " — 2 jobs"
	nvidiaHead := "  blocked: " + reasonNvidia + " — 1 job"
	hunk3090 := "  blocked: " + reason3090 + " — 3 jobs"
	for _, want := range []string{ampereHead, nvidiaHead, hunk3090} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing subheader %q in output:\n%s", want, out)
		}
	}
	if i1, i2, i3 := strings.Index(out, hunk3090), strings.Index(out, nvidiaHead), strings.Index(out, ampereHead); !(i1 < i2 && i2 < i3) {
		t.Fatalf("subheaders out of order in output:\n%s", out)
	}

	// Jobs are indented under their subheader, and the old per-job
	// "    blocked: ..." form is gone.
	for _, want := range []string{
		"    wj1394  ",
		"    wj1392  ",
		"    wj1388  ",
		"    wj1387  ",
		"    wj1386  ",
		"    wj1383  ",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing grouped job row %q in output:\n%s", want, out)
		}
	}
	if strings.Contains(out, "    blocked: ") {
		t.Fatalf("unexpected per-job blocked line survived:\n%s", out)
	}
}

func groupedRowsText(rows []groupedStatusRow) string {
	var b strings.Builder
	for _, r := range rows {
		b.WriteString(r.text)
		b.WriteString("\n")
	}
	return b.String()
}

func TestBuildGroupedStatusRows_HoistsLaunchAndExpandsDisclosure(t *testing.T) {
	now := time.Unix(5_000, 0)
	mkJob := func(id int64, desc string) *db.Job {
		return &db.Job{
			ID:                 id,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        desc,
			QueuedAt:           4_000,
			QueueBlockedReason: "no rental headroom; running instances couldn't accept this job",
		}
	}
	jobs := []*db.Job{
		mkJob(2030, "continuous-thought EXP-051"),
		mkJob(2029, "adaptive-escalation EXP-011"),
	}
	detail := map[int64]*blockreason.Structured{
		2030: {
			Summary: "no rental headroom; running instances couldn't accept this job: disk insufficient",
			Launch:  "no rental headroom",
			Reuse: []blockreason.ReuseRejection{
				{Instance: "wi1023", Reason: "disk insufficient: need=42GB free=12GB"},
				{Instance: "wi1044", Reason: "GPU class mismatch: job=ampere instance=ada"},
			},
		},
		2029: {
			Summary: "no rental headroom; running instances couldn't accept this job",
			Launch:  "no rental headroom",
			Reuse: []blockreason.ReuseRejection{
				{Instance: "wi1023", Reason: "grace period too short: 40s remaining"},
			},
		},
	}
	opts := groupedStatusRenderOptions{
		now:             now,
		blockedDetail:   detail,
		expandedBlocked: map[int64]bool{2030: true},
	}
	out := groupedRowsText(buildGroupedStatusRowsWithOptions(jobs, 0, opts))

	if c := strings.Count(out, "launch blocked for all: no rental headroom"); c != 1 {
		t.Fatalf("expected launch blocker hoisted to exactly one line, got %d:\n%s", c, out)
	}
	if !strings.Contains(out, "▾") || !strings.Contains(out, "▸") {
		t.Fatalf("expected both expanded (▾) and collapsed (▸) disclosure markers:\n%s", out)
	}
	for _, want := range []string{
		"reuse wi1023  disk insufficient: need=42GB free=12GB",
		"reuse wi1044  GPU class mismatch: job=ampere instance=ada",
		"new instance  no rental headroom",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing expanded detail line %q:\n%s", want, out)
		}
	}
	// The collapsed job's per-instance disclosure detail must not be rendered.
	// Its reuse headline still appears on the bucket subheader; only the
	// indented "reuse <instance>  ..." detail line should be absent.
	if strings.Contains(out, "reuse wi1023  grace period") {
		t.Fatalf("collapsed job disclosure detail leaked into output:\n%s", out)
	}
}

func TestBuildGroupedStatusRows_HoistedRetryableOfferUnavailableIsWaiting(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{ID: 2030, Status: db.StatusQueued, Project: "proj", Description: "a", QueuedAt: 4_000},
		{ID: 2029, Status: db.StatusQueued, Project: "proj", Description: "b", QueuedAt: 4_000},
	}
	launchReason := "offer unavailable: pod create --gpu-id: There are no longer any instances available with the requested specifications. Please refresh and try again."
	detail := map[int64]*blockreason.Structured{
		2030: {Launch: launchReason},
		2029: {Launch: launchReason},
	}

	out := groupedRowsText(buildGroupedStatusRowsWithOptions(jobs, 0, groupedStatusRenderOptions{
		now:           now,
		blockedDetail: detail,
	}))
	if !strings.Contains(out, "launch waiting for all: offer unavailable: pod create --gpu-id: requested instance type is no longer available; Weft will retry with fresh offers") {
		t.Fatalf("missing launch waiting hoist:\n%s", out)
	}
	for _, unwanted := range []string{"launch blocked for all", "Please refresh", "again.;"} {
		if strings.Contains(out, unwanted) {
			t.Fatalf("unexpected %q in output:\n%s", unwanted, out)
		}
	}
}

// TestBuildGroupedStatusRows_FingerprintRollsUpDistinctLaunchStrings is the
// regression for the user-visible bug that motivated the error-class
// coalescing work: eighteen jobs hitting the same upstream vastai 400
// (driver_vers) were rendered as four separate "blocked: planner: search
// offers …" buckets because the per-group filter prefix differs. With the
// fingerprint plumbing in place those four launch strings still differ, but
// they share Structured.Fingerprint — and the renderer must (a) emit one
// user-facing rollup row without exposing the raw fingerprint and (b) collapse
// the bucket key to that shared cause instead of four cosmetic prefixes.
func TestBuildGroupedStatusRows_FingerprintRollsUpDistinctLaunchStrings(t *testing.T) {
	now := time.Unix(5_000, 0)
	fingerprint := "vastai/search-offers/400/bad-field:driver_vers"
	mkJob := func(id int64) *db.Job {
		return &db.Job{
			ID:                 id,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        "desc",
			QueuedAt:           4_000,
			QueueBlockedReason: "blocked",
		}
	}
	jobs := []*db.Job{mkJob(2265), mkJob(2350), mkJob(2398), mkJob(2407)}
	detail := map[int64]*blockreason.Structured{
		2265: {
			Summary:     "planner: search offers gpu_ram>=82 disk_space>=60 …",
			Launch:      "planner: search offers gpu_ram>=82 disk_space>=60 …",
			Fingerprint: fingerprint,
		},
		2350: {
			Summary:     "planner: search offers gpu_ram>=82 disk_space>=201 …",
			Launch:      "planner: search offers gpu_ram>=82 disk_space>=201 …",
			Fingerprint: fingerprint,
		},
		2398: {
			Summary:     "planner: search offers gpu_ram>=10 disk_space>=50 …",
			Launch:      "planner: search offers gpu_ram>=10 disk_space>=50 …",
			Fingerprint: fingerprint,
		},
		2407: {
			Summary:     "planner: search offers gpu_ram>=20 disk_space>=114 …",
			Launch:      "planner: search offers gpu_ram>=20 disk_space>=114 …",
			Fingerprint: fingerprint,
		},
	}
	out := groupedRowsText(buildGroupedStatusRowsWithOptions(jobs, 0, groupedStatusRenderOptions{
		now:           now,
		blockedDetail: detail,
	}))

	// One hoist row, naming the user-facing cause without a duplicate incident row.
	hoist := "launch blocked for all: provider rejected the offer-search filter field driver_vers"
	if c := strings.Count(out, hoist); c != 1 {
		t.Fatalf("expected one hoist row %q, got %d:\n%s", hoist, c, out)
	}
	if strings.Contains(out, "incident:") {
		t.Fatalf("incident rollup should not duplicate a section hoist:\n%s", out)
	}
	if strings.Contains(out, "⚠") {
		t.Fatalf("shared failure should not render a warning icon:\n%s", out)
	}
	if strings.Contains(out, fingerprint) {
		t.Fatalf("raw fingerprint leaked into user-facing output:\n%s", out)
	}
	// The cosmetic per-prefix buckets must not appear as their own subheaders.
	for _, leak := range []string{
		"blocked: planner: search offers gpu_ram>=82 disk_space>=60",
		"blocked: planner: search offers gpu_ram>=10 disk_space>=50",
	} {
		if strings.Contains(out, leak) {
			t.Fatalf("cosmetic per-prefix bucket %q leaked into output:\n%s", leak, out)
		}
	}
	// "no running instances to reuse" must not appear as a bucket — when
	// there are zero reuse rejections to enumerate, the section hoist already
	// explains the failure; that bucket label is non-actionable noise.
	if strings.Contains(out, "no running instances to reuse") {
		t.Fatalf("empty-reuse bucket label leaked into output:\n%s", out)
	}
}

// TestBuildGroupedStatusRows_SingleJobFingerprintDoesNotRollUp verifies that a
// single blocked job does not appear as an "incident" — a one-off failure is
// a job problem, not a systemic incident.
func TestBuildGroupedStatusRows_SingleJobFingerprintDoesNotRollUp(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{{
		ID:                 99,
		Status:             db.StatusQueued,
		Project:            "proj",
		Description:        "lone",
		QueuedAt:           4_000,
		QueueBlockedReason: "blocked",
	}}
	detail := map[int64]*blockreason.Structured{
		99: {
			Summary:     "planner: search offers …",
			Launch:      "planner: search offers …",
			Fingerprint: "vastai/search-offers/400/bad-field:driver_vers",
		},
	}
	out := groupedRowsText(buildGroupedStatusRowsWithOptions(jobs, 0, groupedStatusRenderOptions{
		now:           now,
		blockedDetail: detail,
	}))
	if strings.Contains(out, "incident:") {
		t.Fatalf("incident rollup must not fire for a single job:\n%s", out)
	}
	if strings.Contains(out, "⚠ ") {
		t.Fatalf("single job fingerprint should not render a warning icon:\n%s", out)
	}
}

// TestBuildGroupedStatusRows_HoistScopedWhenSubsetSharesBlocker verifies
// that when only a subset of section jobs carries placement-failure detail
// with a shared blocker (the rest deferred for unrelated reasons that
// don't persist a Structured breakdown, e.g. offer-race dedup), the hoist
// line reads "for N of M" instead of overstating "for all". This is the
// fix for the live TUI observation: 4 of 11 unplaced jobs shared the
// empty-result fingerprint while 7 had no Structured at all, and the
// hoist used to claim "for all".
func TestBuildGroupedStatusRows_HoistScopedWhenSubsetSharesBlocker(t *testing.T) {
	now := time.Unix(5_000, 0)
	mkJob := func(id int64) *db.Job {
		return &db.Job{
			ID:                 id,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        "desc",
			QueuedAt:           4_000,
			QueueBlockedReason: "blocked",
		}
	}
	jobs := []*db.Job{mkJob(1), mkJob(2), mkJob(3), mkJob(4), mkJob(5)}
	// Two jobs share the empty-offers blocker; three have no Structured
	// detail at all (the offer-race deferral path).
	detail := map[int64]*blockreason.Structured{
		1: {Launch: "no compatible offers", Fingerprint: "vastai/search-offers/empty-result:no-offers", Reuse: []blockreason.ReuseRejection{{Instance: "wi1", Reason: "x"}}},
		2: {Launch: "no compatible offers", Fingerprint: "vastai/search-offers/empty-result:no-offers", Reuse: []blockreason.ReuseRejection{{Instance: "wi1", Reason: "x"}}},
	}
	out := groupedRowsText(buildGroupedStatusRowsWithOptions(jobs, 0, groupedStatusRenderOptions{
		now:           now,
		blockedDetail: detail,
	}))
	if strings.Contains(out, "launch blocked for all:") {
		t.Fatalf("hoist must not claim 'for all' when only a subset shares the blocker:\n%s", out)
	}
	if !strings.Contains(out, "launch blocked for 2 of 5: no compatible offers") {
		t.Fatalf("expected scoped hoist 'for 2 of 5', got:\n%s", out)
	}
}

func TestBuildGroupedStatusRows_SharedNoOffersFingerprintRendersOnceHuman(t *testing.T) {
	now := time.Unix(5_000, 0)
	mkJob := func(id int64, reason string) *db.Job {
		return &db.Job{
			ID:                 id,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        "desc",
			QueuedAt:           4_000,
			QueueBlockedReason: reason,
		}
	}
	fingerprint := "vastai/search-offers/empty-result:no-offers"
	jobs := []*db.Job{
		mkJob(4152, "planner: no offers from providers for gpu=A40"),
		mkJob(4154, "1 offer rejected (predicted survival 43% < 80%)"),
	}
	detail := map[int64]*blockreason.Structured{
		4152: {Launch: "planner: no offers from providers for gpu=A40 vram>=20GB disk>=186GB", Fingerprint: fingerprint},
		4154: {Launch: "planner: no offers from providers for gpu=RTX-4080-SUPER vram>=20GB disk>=186GB", Fingerprint: fingerprint},
	}
	out := groupedRowsText(buildGroupedStatusRowsWithOptions(jobs, 0, groupedStatusRenderOptions{
		now:           now,
		blockedDetail: detail,
	}))

	hoist := "launch blocked for all: no matching rental offers from providers"
	if c := strings.Count(out, hoist); c != 1 {
		t.Fatalf("expected exactly one human-facing hoist %q, got %d:\n%s", hoist, c, out)
	}
	for _, unwanted := range []string{"⚠", "incident:", fingerprint} {
		if strings.Contains(out, unwanted) {
			t.Fatalf("unexpected %q in output:\n%s", unwanted, out)
		}
	}
}

func TestBuildGroupedStatusRows_HoistedSubsetRowsPrecedeUnrelatedBuckets(t *testing.T) {
	now := time.Unix(5_000, 0)
	mkJob := func(id int64, reason string) *db.Job {
		return &db.Job{
			ID:                 id,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        "desc",
			QueuedAt:           4_000,
			QueueBlockedReason: reason,
		}
	}
	jobs := []*db.Job{
		mkJob(4154, "1 offer rejected (predicted survival 43% < 80%)"),
		mkJob(4152, "planner: no offers from providers for gpu=A40"),
		mkJob(4166, "planner: no offers from providers for gpu=RTX-2080-TI"),
	}
	detail := map[int64]*blockreason.Structured{
		4152: {Launch: "planner: no offers from providers for gpu=A40", Fingerprint: "vastai/search-offers/empty-result:no-offers"},
		4166: {Launch: "planner: no offers from providers for gpu=RTX-2080-TI", Fingerprint: "vastai/search-offers/empty-result:no-offers"},
	}
	out := groupedRowsText(buildGroupedStatusRowsWithOptions(jobs, 0, groupedStatusRenderOptions{
		now:           now,
		blockedDetail: detail,
	}))

	hoist := "launch blocked for 2 of 3: no matching rental offers from providers"
	otherBucket := "blocked: 1 offer rejected (predicted survival 43% < 80%)"
	job4152 := " ▸ wj4152"
	job4166 := " ▸ wj4166"
	job4154 := "    wj4154"
	for _, want := range []string{hoist, otherBucket, job4152, job4166, job4154} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q:\n%s", want, out)
		}
	}
	if !(strings.Index(out, hoist) < strings.Index(out, job4152) &&
		strings.Index(out, job4166) < strings.Index(out, otherBucket) &&
		strings.Index(out, otherBucket) < strings.Index(out, job4154)) {
		t.Fatalf("hoisted jobs should render before unrelated blocker bucket:\n%s", out)
	}
	if strings.Contains(out, "vastai/search-offers/empty-result:no-offers") {
		t.Fatalf("raw fingerprint leaked into user-facing output:\n%s", out)
	}
}

// TestCommonLaunchBlocker_ThreeJobsDifferentLaunchesNoFingerprints is a
// regression for a subtle bug introduced when commonLaunchBlocker grew
// fingerprint support: with ≥3 placement-failure jobs that disagree on
// launch AND carry no fingerprints, the function used to return the
// last-seen launch as if it were shared. Now it must return "" — the user
// must not see a hoist that claims something shared that isn't.
func TestCommonLaunchBlocker_ThreeJobsDifferentLaunchesNoFingerprints(t *testing.T) {
	jobs := []*db.Job{{ID: 1}, {ID: 2}, {ID: 3}}
	detail := map[int64]*blockreason.Structured{
		1: {Launch: "no rental headroom", Reuse: []blockreason.ReuseRejection{{Instance: "wi1", Reason: "x"}}},
		2: {Launch: "no compatible offers", Reuse: []blockreason.ReuseRejection{{Instance: "wi1", Reason: "x"}}},
		3: {Launch: "search offers: 400", Reuse: []blockreason.ReuseRejection{{Instance: "wi1", Reason: "x"}}},
	}
	if got, _ := commonLaunchBlocker(jobs, detail); got != "" {
		t.Fatalf("commonLaunchBlocker = %q, want empty (three distinct launches, no fingerprints)", got)
	}
}

func TestBuildGroupedStatusRows_NoHoistWhenLaunchBlockersDiffer(t *testing.T) {
	now := time.Unix(5_000, 0)
	mkJob := func(id int64) *db.Job {
		return &db.Job{
			ID:                 id,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        "desc",
			QueuedAt:           4_000,
			QueueBlockedReason: "blocked",
		}
	}
	jobs := []*db.Job{mkJob(1), mkJob(2)}
	detail := map[int64]*blockreason.Structured{
		1: {Summary: "a", Launch: "no rental headroom", Reuse: []blockreason.ReuseRejection{{Instance: "wi1", Reason: "disk insufficient"}}},
		2: {Summary: "b", Launch: "no compatible offers", Reuse: []blockreason.ReuseRejection{{Instance: "wi1", Reason: "disk insufficient"}}},
	}
	out := groupedRowsText(buildGroupedStatusRowsWithOptions(jobs, 0, groupedStatusRenderOptions{
		now:           now,
		blockedDetail: detail,
	}))
	if strings.Contains(out, "launch blocked for all:") {
		t.Fatalf("launch blocker should not be hoisted when blockers differ:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_UnplacedWithoutBlockedReasonStaysUngrouped(t *testing.T) {
	now := time.Unix(5_000, 0)
	reason := "planner: no offers from providers for gpu=3090 vram>=20GB reliability>=0.95"
	jobs := []*db.Job{
		{
			ID:                 201,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        "has reason",
			QueuedAt:           4_000,
			QueueBlockedReason: reason,
		},
		{
			ID:          202,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "no reason",
			QueuedAt:    4_000,
		},
	}
	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)

	headWant := "  blocked: " + reason
	if !strings.Contains(out, headWant) {
		t.Fatalf("missing subheader %q in output:\n%s", headWant, out)
	}
	// Grouped job is indented; ungrouped job uses the base indent.
	if !strings.Contains(out, "    wj201  ") {
		t.Fatalf("missing indented grouped row for wj201 in output:\n%s", out)
	}
	lines := strings.Split(out, "\n")
	foundUngrouped := false
	for _, line := range lines {
		if strings.HasPrefix(line, "    wj202  ") {
			foundUngrouped = true
			break
		}
	}
	if !foundUngrouped {
		t.Fatalf("expected ungrouped row starting with '    wj202  ', got:\n%s", out)
	}

	// Ungrouped row must follow the grouped subheader+job.
	if strings.Index(out, "wj202") < strings.Index(out, headWant) {
		t.Fatalf("ungrouped row should trail grouped output in:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_UnplacedShowsCreatedNotQueuedAge(t *testing.T) {
	// Each autopilot retry pass closes the open attempt and creates a new
	// one, which stamps queued_at to "now" via createAttemptTx. The
	// unplaced section must show the job's true age (CreatedAt), not the
	// freshly-reset QueuedAt.
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{
			ID:          1561,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "blocked job",
			CreatedAt:   2_600,             // job was created 40m ago
			QueuedAt:    now.Unix() - 2*60, // last retry 2m ago
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	want := "  wj1561  proj  blocked job  created 40m ago"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
	if strings.Contains(out, "queued 2m ago") {
		t.Fatalf("unplaced row should not show reset queued_at as the age:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_ShowsRetryPendingTimingForUnplacedRetry(t *testing.T) {
	now := time.Unix(5_000, 0)
	end := int64(4_940)
	jobs := []*db.Job{
		{
			ID:          51,
			Status:      db.StatusQueued,
			Project:     "proj",
			Description: "retry me",
			QueuedAt:    4_000,
			EndTime:     &end,
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	want := "  wj51  proj  retry me  retry pending 1m ago"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
}

// Regression: the runaway breaker pause used to display as "retry pending",
// which implies a backoff timer counting down. The pause is actually
// conditional on a successful auto-probe; "breaker paused" tells the user
// the autopilot has stepped back deliberately.
func TestRenderJobListGroupedStatusPlainAt_ShowsBreakerPausedTimingForRunawayBreaker(t *testing.T) {
	now := time.Unix(5_000, 0)
	end := int64(4_940)
	jobs := []*db.Job{
		{
			ID:                 53,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        "infra breaker",
			QueuedAt:           4_000,
			EndTime:            &end,
			QueueBlockedReason: "new-instance retry paused: repeated infrastructure failures without progress",
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	want := "  wj53  proj  infra breaker  breaker paused 1m ago"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
	if !strings.Contains(out, "  paused: repeated infrastructure failures without progress — 1 job") {
		t.Fatalf("missing paused bucket header:\n%s", out)
	}
	if strings.Contains(out, "blocked: paused:") {
		t.Fatalf("pause reason rendered as blocked:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_ShowsRetryRejectedTimingForBudgetGate(t *testing.T) {
	now := time.Unix(5_000, 0)
	end := int64(4_940)
	jobs := []*db.Job{
		{
			ID:                 52,
			Status:             db.StatusQueued,
			Project:            "proj",
			Description:        "retry blocked",
			QueuedAt:           4_000,
			EndTime:            &end,
			QueueBlockedReason: "first retry budget exceeded: elapsed 1h2m >= limit 45m",
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	want := "  wj52  proj  retry blocked  retry rejected 1m ago"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_ReclassifiesPendingPlacementWhenLaunchRunning(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2468)
	jobs := []*db.Job{
		{
			ID:          70,
			Status:      db.StatusPendingPlacement,
			LaunchID:    &launchID,
			Project:     "proj",
			Description: "stale launch pending",
			QueuedAt:    4_700,
		},
	}

	out := renderJobListGroupedStatusPlainAt(
		jobs,
		0,
		nil,
		map[int64]string{launchID: db.LaunchStatusRunning},
		nil,
		nil,
		nil,
		now,
	)
	if !strings.Contains(out, "Queued (1)") {
		t.Fatalf("expected queued section, got:\n%s", out)
	}
	if strings.Contains(out, "Launching (1)") {
		t.Fatalf("did not expect launching section, got:\n%s", out)
	}
	if !strings.Contains(out, "wj70") || !strings.Contains(out, "placed 5m ago") {
		t.Fatalf("missing queued timing row in output:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_AlignsTimingSuffixToRightEdge(t *testing.T) {
	now := time.Unix(5_000, 0)
	width := 100
	jobs := []*db.Job{
		{
			ID:          61,
			Status:      db.StatusRunning,
			Host:        "cool30",
			Project:     "short-proj",
			Description: "short desc",
			StartTime:   4_200,
		},
		{
			ID:          62,
			Status:      db.StatusRunning,
			Host:        "cool30",
			Project:     "very-long-project-name",
			Description: "this is a much longer description that would otherwise force ragged started timing text",
			StartTime:   4_200,
		},
	}

	out := renderJobListGroupedStatusPlainAt(jobs, width, nil, nil, nil, nil, nil, now)
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) < 3 {
		t.Fatalf("expected section header + 2 rows, got:\n%s", out)
	}

	row1 := lines[1]
	row2 := lines[2]
	token := "  ETA "
	idx1 := strings.Index(row1, token)
	idx2 := strings.Index(row2, token)
	if idx1 < 0 || idx2 < 0 {
		t.Fatalf("expected both rows to contain ETA suffix:\n%s", out)
	}
	col1 := lipgloss.Width(row1[:idx1])
	col2 := lipgloss.Width(row2[:idx2])
	if col1 != col2 {
		t.Fatalf("suffix columns do not align: col1=%d col2=%d\n%s", col1, col2, out)
	}
	if lipgloss.Width(row1) != width || lipgloss.Width(row2) != width {
		t.Fatalf("row widths should fill terminal width=%d; got row1=%d row2=%d\n%s",
			width, lipgloss.Width(row1), lipgloss.Width(row2), out)
	}
}

// Jobs in pending_placement with no launch attached are unplaced, regardless
// of how recently they entered that state. The grouped-list detail line
// already labels these "unplaced" via TargetKind; the group classification
// must agree — otherwise the section header and the selected-job footer
// disagree (see wj1307-style reports).
func TestRenderJobListGroupedStatusPlainAt_PendingPlacementWithoutLaunchIsUnplaced(t *testing.T) {
	now := time.Unix(5_000, 0)
	pending := db.StatusPendingPlacement
	cases := []struct {
		name      string
		pendingAt *int64
	}{
		{"fresh (just submitted)", ptrInt64(now.Add(-30 * time.Second).Unix())},
		{"stale (long pending)", ptrInt64(now.Add(-10 * time.Minute).Unix())},
		{"no pending_at recorded", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jobs := []*db.Job{
				{
					ID:            71,
					Status:        db.StatusQueued,
					PendingStatus: &pending,
					PendingAt:     tc.pendingAt,
					Project:       "proj",
					Description:   "pending placement",
					QueuedAt:      4_700,
				},
			}
			out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
			if !strings.Contains(out, "Unplaced (1)") {
				t.Fatalf("expected unplaced section, got:\n%s", out)
			}
			if strings.Contains(out, "Launching") {
				t.Fatalf("did not expect launching section, got:\n%s", out)
			}
		})
	}
}

func ptrInt64(v int64) *int64 { return &v }

func TestRenderJobListGroupedStatusPlainAt_QueuedCloudJob_BucketsByLaunchStatus(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(5551)
	job := &db.Job{
		ID:          80,
		Status:      db.StatusQueued,
		LaunchID:    &launchID,
		Project:     "proj",
		Description: "cloud queued",
		QueuedAt:    4_900,
	}

	siblingRunning := &db.Job{
		ID:          99,
		Status:      db.StatusRunning,
		LaunchID:    &launchID,
		Project:     "proj",
		Description: "sibling running",
	}

	cases := []struct {
		name         string
		launchStatus string
		liveState    map[int64]*db.LaunchLiveState
		siblings     []*db.Job
		wantSection  string
	}{
		{"planned", db.LaunchStatusPlanned, nil, nil, "Launching (1)"},
		{"launching", db.LaunchStatusLaunching, nil, nil, "Launching (1)"},
		// Instance VM is up but no sibling is genuinely running: treat as
		// still launching (agent hasn't dispatched yet).
		{"running_no_active_job", db.LaunchStatusRunning, nil, nil, "Launching (1)"},
		// Stale JobProgressID must not matter — without a genuinely
		// running sibling we still bucket as launching.
		{
			"running_stale_progress_id",
			db.LaunchStatusRunning,
			map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, JobProgressID: 99}},
			nil,
			"Launching (1)",
		},
		// The active job may be filtered out of this view. The live phase
		// still tells us the launch is running a job, so this job is queued
		// behind it rather than waiting for the rental to launch.
		{
			"running_live_phase_active",
			db.LaunchStatusRunning,
			map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, InstancePhase: "running:99"}},
			nil,
			"Queued (1)",
		},
		// A sibling is actually Running on this launch, so this job is
		// queued behind it.
		{
			"running_sibling_active",
			db.LaunchStatusRunning,
			nil,
			[]*db.Job{siblingRunning},
			"Queued (1)",
		},
		{"failed", db.LaunchStatusFailed, nil, nil, "Unplaced (1)"},
		{"cancelled", db.LaunchStatusCancelled, nil, nil, "Unplaced (1)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jobs := append([]*db.Job{job}, tc.siblings...)
			out := renderJobListGroupedStatusPlainAt(
				jobs,
				0,
				tc.liveState,
				map[int64]string{launchID: tc.launchStatus},
				nil,
				nil,
				nil,
				now,
			)
			if !strings.Contains(out, tc.wantSection) {
				t.Fatalf("expected %q for launch status %q, got:\n%s", tc.wantSection, tc.launchStatus, out)
			}
		})
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingShowsPhaseAndElapsed(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2329)
	jobs := []*db.Job{
		{
			ID:          1725,
			Status:      db.StatusQueued,
			LaunchID:    &launchID,
			Project:     "proj",
			Description: "launching job",
			QueuedAt:    4_800,
		},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID:   map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, BootstrapStage: "deps_installing"}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID:       map[int64]*db.Launch{launchID: {ID: launchID, CreatedAt: 4_700}},
		now:              now,
	})
	want := "    wj1725  proj  launching job  deps installing · 5m ago"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
	if strings.Contains(out, "instance wi2329 starting") {
		t.Fatalf("old launching suffix still rendered:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingGroupsMultiJobInstance(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2329)
	jobs := []*db.Job{
		{ID: 1734, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "second"},
		{ID: 1725, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "first"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID:   map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, BootstrapStage: "image_pull"}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID:       map[int64]*db.Launch{launchID: {ID: launchID, CreatedAt: 4_866}},
		now:              now,
		launchSpinner:    "⠹",
		launchingETA: groupedStatusLaunchingETA{
			totalP50:     5 * time.Minute,
			totalSamples: 5,
		},
	})
	for _, want := range []string{
		"  ⠹ wi2329 — image pulling · 2m ago · ~2m remaining (2 jobs)",
		"    wj1725  proj  first",
		"    wj1734  proj  second",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in output:\n%s", want, out)
		}
	}
	if strings.Index(out, "wj1725") > strings.Index(out, "wj1734") {
		t.Fatalf("jobs not sorted by ID in launch bucket:\n%s", out)
	}
}

// bubbles' Dot spinner frames end in a space; the launching glyph must still
// occupy one cell so the job ID lines up with the ⌂/☁ rows.
func TestGroupedStatusLaunchingGlyphTrimsSpinnerPadding(t *testing.T) {
	launchID := int64(2340)
	job := &db.Job{ID: 1760, Status: db.StatusQueued, LaunchID: &launchID}
	if got := groupedStatusLaunchingGlyph(job, nil, "⣾ "); got != "⣾" {
		t.Fatalf("glyph = %q, want %q", got, "⣾")
	}
	if got := groupedStatusLaunchingGlyph(job, nil, " "); got != "" {
		t.Fatalf("blank spinner glyph = %q, want empty", got)
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingReadySuppressesZeroRemaining(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2332)
	jobs := []*db.Job{
		{ID: 1749, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "ready job"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID:   map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, BootstrapStage: "ready"}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID:       map[int64]*db.Launch{launchID: {ID: launchID, CreatedAt: 4_000}},
		now:              now,
		launchSpinner:    "⠸",
		launchingETA: groupedStatusLaunchingETA{
			totalP50:     10 * time.Minute,
			totalSamples: 8,
		},
	})
	want := "  ✓ wj1749  proj  ready job  agent ready · 16m ago"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in output:\n%s", want, out)
	}
	if strings.Contains(out, "~0s remaining") {
		t.Fatalf("did not expect zero remaining ETA:\n%s", out)
	}
	if strings.Contains(out, "overdue") {
		t.Fatalf("expected p50 overrun to stay advisory, got:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingUsesConditionalTailAfterP50(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2339)
	jobs := []*db.Job{
		{ID: 1760, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "tail job"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID: map[int64]*db.LaunchLiveState{launchID: {
			LaunchID:       launchID,
			BootstrapStage: "post_job_uploads_drained:3714",
		}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID:       map[int64]*db.Launch{launchID: {ID: launchID, CreatedAt: now.Add(-12 * time.Minute).Unix()}},
		now:              now,
		launchingETA: groupedStatusLaunchingETA{
			totalP50: 10 * time.Minute,
			totalDurations: db.BootstrapDurations{
				10 * time.Minute,
				15 * time.Minute,
				22 * time.Minute,
				24 * time.Minute,
				30 * time.Minute,
			},
			totalSamples: 5,
		},
	})
	if !strings.Contains(out, "~12m remaining") {
		t.Fatalf("expected conditional-tail ETA after p50 overrun:\n%s", out)
	}
	if strings.Contains(out, "~0s remaining") {
		t.Fatalf("did not expect zero remaining ETA:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingHidesETAWithoutTailEvidence(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2341)
	jobs := []*db.Job{
		{ID: 1761, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "long tail"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID: map[int64]*db.LaunchLiveState{launchID: {
			LaunchID:       launchID,
			BootstrapStage: "post_job_uploads_drained:3714",
		}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID:       map[int64]*db.Launch{launchID: {ID: launchID, CreatedAt: now.Add(-42 * time.Minute).Unix()}},
		now:              now,
		launchingETA: groupedStatusLaunchingETA{
			totalP50: 10 * time.Minute,
			totalDurations: db.BootstrapDurations{
				2 * time.Minute,
				4 * time.Minute,
				6 * time.Minute,
				8 * time.Minute,
				10 * time.Minute,
			},
			totalSamples: 5,
		},
	})
	if strings.Contains(out, "remaining") {
		t.Fatalf("expected no ETA without conditional tail evidence:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingOverdueUsesBootstrapDeadline(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2333)
	deadline := now.Add(-time.Second).Unix()
	jobs := []*db.Job{
		{ID: 1751, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "deadline job"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID:   map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, BootstrapStage: "deps_installing"}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID: map[int64]*db.Launch{launchID: {
			ID:                    launchID,
			CreatedAt:             now.Add(-2 * time.Minute).Unix(),
			BootstrapDeadlineUnix: &deadline,
		}},
		now: now,
		launchingETA: groupedStatusLaunchingETA{
			totalP50:     10 * time.Minute,
			totalSamples: 8,
		},
	})
	if !strings.Contains(out, "overdue") {
		t.Fatalf("expected overdue once bootstrap deadline is exceeded:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingDeadlineCountdownAppearsWhenClose(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2336)
	deadline := now.Add(5 * time.Minute).Unix()
	jobs := []*db.Job{
		{ID: 1753, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "near deadline"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID:   map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, BootstrapStage: "deps_installing"}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID: map[int64]*db.Launch{launchID: {
			ID:                    launchID,
			CreatedAt:             now.Add(-2 * time.Minute).Unix(),
			BootstrapDeadlineUnix: &deadline,
		}},
		now: now,
		launchingETA: groupedStatusLaunchingETA{
			totalP50:     10 * time.Minute,
			totalSamples: 8,
		},
	})
	if !strings.Contains(out, "terminate in 5m0s") {
		t.Fatalf("expected deadline countdown when within warn window, got:\n%s", out)
	}
	if strings.Contains(out, "overdue") {
		t.Fatalf("did not expect overdue while deadline is still in the future:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingFarFutureDeadlineSuppressesCountdown(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2337)
	deadline := now.Add(30 * time.Minute).Unix()
	jobs := []*db.Job{
		{ID: 1754, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "far deadline"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID:   map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, BootstrapStage: "deps_installing"}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID: map[int64]*db.Launch{launchID: {
			ID:                    launchID,
			CreatedAt:             now.Add(-2 * time.Minute).Unix(),
			BootstrapDeadlineUnix: &deadline,
		}},
		now: now,
		launchingETA: groupedStatusLaunchingETA{
			totalP50:     10 * time.Minute,
			totalSamples: 8,
		},
	})
	if strings.Contains(out, "terminate in") {
		t.Fatalf("did not expect deadline countdown when comfortably ahead of deadline:\n%s", out)
	}
}

// Regression: queued jobs on a LaunchStatusRunning launch whose agent has
// been ready at least once should land in the Queued section, not Launching,
// even when no job is currently active and the instance phase is one of the
// between-jobs phases (e.g. post_job_uploads_drained).
func TestRenderJobListGroupedStatusPlainAt_EverReadyLaunchKeepsQueuedJobsInQueuedSection(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2338)
	agentReadyAt := now.Add(-30 * time.Minute).Unix()
	jobs := []*db.Job{
		{ID: 1755, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "between jobs"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID: map[int64]*db.LaunchLiveState{launchID: {
			LaunchID:      launchID,
			InstancePhase: "post_job_uploads_drained:2375",
		}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusRunning},
		launchByID: map[int64]*db.Launch{launchID: {
			ID:               launchID,
			Status:           db.LaunchStatusRunning,
			CreatedAt:        now.Add(-1 * time.Hour).Unix(),
			AgentReadyAtUnix: &agentReadyAt,
		}},
		now: now,
	})
	if !strings.Contains(out, "Queued (1)") {
		t.Fatalf("expected ever-ready running launch to bucket queued job into Queued, got:\n%s", out)
	}
	if strings.Contains(out, "Launching (") {
		t.Fatalf("did not expect Launching section for ever-ready running launch:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingFutureDeadlineSuppressesOverdue(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(2334)
	deadline := now.Add(10 * time.Minute).Unix()
	providerRunningAt := now.Add(-2 * time.Minute).Unix()
	jobs := []*db.Job{
		{ID: 1752, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "runpod job"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID:   map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, BootstrapStage: "deps_installing"}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID: map[int64]*db.Launch{launchID: {
			ID:                    launchID,
			CreatedAt:             now.Add(-30 * time.Minute).Unix(),
			ProviderRunningAt:     &providerRunningAt,
			BootstrapDeadlineUnix: &deadline,
		}},
		now: now,
		launchingETA: groupedStatusLaunchingETA{
			totalP50:     time.Minute,
			totalSamples: 8,
		},
	})
	if strings.Contains(out, "overdue") {
		t.Fatalf("did not expect overdue before provider-scoped bootstrap deadline:\n%s", out)
	}
	if !strings.Contains(out, "2m ago") {
		t.Fatalf("expected launch elapsed to use bootstrap origin, got:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingPrefersMatureStageETA(t *testing.T) {
	now := time.Unix(5_000_000, 0)
	launchID := int64(2340)
	jobs := []*db.Job{
		{ID: 1750, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "stage eta"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID:   map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, BootstrapStage: "deps_installing"}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID:       map[int64]*db.Launch{launchID: {ID: launchID, CreatedAt: now.Add(-9 * time.Minute).Unix()}},
		now:              now,
		launchingETA: groupedStatusLaunchingETA{
			totalP50:     10 * time.Minute,
			totalSamples: 8,
			stageByName: map[string]groupedStatusLaunchingStageETA{
				"deps_installing": {
					p50:     2 * time.Minute,
					samples: 6,
					oldest:  now.Add(-15 * 24 * time.Hour).Unix(),
				},
			},
			stageEnteredAtByLaunch: map[int64]int64{launchID: now.Add(-30 * time.Second).Unix()},
		},
	})
	want := "~1m remaining"
	if !strings.Contains(out, want) {
		t.Fatalf("missing stage ETA %q in output:\n%s", want, out)
	}
	if strings.Contains(out, "overdue") {
		t.Fatalf("used total-bootstrap ETA instead of mature stage ETA:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_LaunchingStageUsesConditionalTailAfterP50(t *testing.T) {
	now := time.Unix(5_000_000, 0)
	launchID := int64(2342)
	jobs := []*db.Job{
		{ID: 1762, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "stage tail"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		launchLiveByID:   map[int64]*db.LaunchLiveState{launchID: {LaunchID: launchID, BootstrapStage: "deps_installing"}},
		launchStatusByID: map[int64]string{launchID: db.LaunchStatusLaunching},
		launchByID:       map[int64]*db.Launch{launchID: {ID: launchID, CreatedAt: now.Add(-9 * time.Minute).Unix()}},
		now:              now,
		launchingETA: groupedStatusLaunchingETA{
			totalP50:     10 * time.Minute,
			totalSamples: 8,
			stageByName: map[string]groupedStatusLaunchingStageETA{
				"deps_installing": {
					p50: 2 * time.Minute,
					durations: db.BootstrapDurations{
						time.Minute,
						2 * time.Minute,
						5 * time.Minute,
						8 * time.Minute,
						9 * time.Minute,
						10 * time.Minute,
					},
					samples: 6,
					oldest:  now.Add(-15 * 24 * time.Hour).Unix(),
				},
			},
			stageEnteredAtByLaunch: map[int64]int64{launchID: now.Add(-4 * time.Minute).Unix()},
		},
	})
	if !strings.Contains(out, "~5m remaining") {
		t.Fatalf("expected conditional stage-tail ETA after p50 overrun:\n%s", out)
	}
	if strings.Contains(out, "~0s remaining") {
		t.Fatalf("did not expect zero remaining ETA:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_PausedJobBucketsToPausedSection(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{
		{ID: 81, Status: db.StatusPaused, Host: "cool30", Project: "proj", Description: "paused job"},
	}
	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if !strings.Contains(out, "Paused (1)") {
		t.Fatalf("expected Paused section, got:\n%s", out)
	}
	if strings.Contains(out, "Running (") {
		t.Fatalf("did not expect Running section for paused job, got:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_OpenIntentBucketsToPlacing(t *testing.T) {
	// A job with an open MoveIntent / PlacementIntent is mid-placement and
	// should not flicker through Unplaced or Launching while the move runs.
	now := time.Unix(5_000, 0)
	srcLaunch := int64(7)
	jobs := []*db.Job{
		// Rental-source job, queued, open intent — bulk move-to-new in flight.
		{ID: 1657, Status: db.StatusQueued, LaunchID: &srcLaunch, Project: "proj", Description: "rental move"},
		// Inventory-source job, pending_placement, open intent — autopilot
		// relaunch in flight.
		{ID: 1664, Status: db.StatusPendingPlacement, Project: "proj", Description: "relaunch"},
		// Control: queued job with no intent — must NOT render as Placing.
		{ID: 1700, Status: db.StatusQueued, Host: "cool30", Project: "proj", Description: "ordinary queued"},
	}
	placing := map[int64]struct{}{1657: {}, 1664: {}}
	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, placing, map[int64]int64{1657: 4_000}, nil, now)
	if !strings.Contains(out, "Placing (2)") {
		t.Fatalf("expected Placing section with 2 jobs, got:\n%s", out)
	}
	if !strings.Contains(out, "wj1657") || !strings.Contains(out, "placing 16m ago") {
		t.Fatalf("expected Placing row to use open intent age, got:\n%s", out)
	}
	if strings.Contains(out, "Unplaced (") {
		t.Fatalf("did not expect Unplaced section for jobs with open intents, got:\n%s", out)
	}
	if strings.Contains(out, "Launching (") {
		t.Fatalf("did not expect Launching section for jobs with open intents, got:\n%s", out)
	}
	if !strings.Contains(out, "Queued (1)") {
		t.Fatalf("expected ordinary queued job to remain in Queued section, got:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_OpenIntentDoesNotOverrideRunning(t *testing.T) {
	// A stale intent on a job that has already started running must not
	// drag it back to the Placing bucket.
	now := time.Unix(5_000, 0)
	launchID := int64(9)
	jobs := []*db.Job{
		{ID: 42, Status: db.StatusRunning, LaunchID: &launchID, Project: "proj", Command: "python a.py", StartTime: 4_400},
	}
	placing := map[int64]struct{}{42: {}}
	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, placing, nil, nil, now)
	if !strings.Contains(out, "Running (1)") {
		t.Fatalf("expected Running section, got:\n%s", out)
	}
	if strings.Contains(out, "Placing (") {
		t.Fatalf("did not expect Placing section for running job, got:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainWithOptions_UsesPlacementStatusReadModel(t *testing.T) {
	now := time.Unix(5_000, 0)
	launchID := int64(12)
	jobs := []*db.Job{
		{ID: 1801, Status: db.StatusQueued, LaunchID: &launchID, Project: "proj", Description: "moving"},
	}
	out := renderJobListGroupedStatusPlainWithOptions(jobs, 0, groupedStatusRenderOptions{
		placementStatusByJob: map[int64]jobview.PlacementStatus{
			1801: {JobID: 1801, Bucket: jobview.BucketPlacing, DisplayAt: 4_000, HasOpenIntent: true, LaunchID: &launchID},
		},
		placementQueuedAtByJob: map[int64]int64{1801: 4_000},
		now:                    now,
	})
	if !strings.Contains(out, "Placing (1)") {
		t.Fatalf("expected Placing section from placement read model, got:\n%s", out)
	}
	if !strings.Contains(out, "placing 16m ago") {
		t.Fatalf("expected placement read-model time, got:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainWithOptions_ExpandsOpenMoveAttempts(t *testing.T) {
	oldProfile := lipgloss.ColorProfile()
	lipgloss.SetColorProfile(termenv.TrueColor)
	t.Cleanup(func() { lipgloss.SetColorProfile(oldProfile) })

	sourceLaunchID := int64(3656)
	sourceAttemptID := int64(10)
	targetAttemptID := int64(11)
	job := &db.Job{
		ID:          2538,
		Status:      db.StatusRunning,
		LaunchID:    &sourceLaunchID,
		LatestRunID: &sourceAttemptID,
		Project:     "proj",
		Description: "moving job",
	}
	out := renderJobListGroupedStatusPlainWithOptions([]*db.Job{job}, 0, groupedStatusRenderOptions{
		placementStatusByJob: map[int64]jobview.PlacementStatus{
			2538: {
				JobID:  2538,
				Bucket: jobview.BucketRunning,
				Move: &jobview.MoveDisplay{
					IntentID:        1,
					State:           db.MoveIntentStateOpen,
					SourceAttemptID: &sourceAttemptID,
					TargetAttemptID: &targetAttemptID,
					SourceLabel:     "wi3656",
					TargetLabel:     "cool30",
					Phase:           "waiting for destination acceptance",
					AttemptsByID: map[int64]db.JobAttempt{
						sourceAttemptID: {ID: sourceAttemptID, JobID: 2538, AttemptNumber: 1, LaunchID: &sourceLaunchID, Status: db.StatusRunning},
						targetAttemptID: {ID: targetAttemptID, JobID: 2538, AttemptNumber: 2, Host: "cool30", Status: db.StatusQueued},
					},
				},
			},
		},
		now: time.Unix(10_000, 0),
	})
	if !strings.Contains(out, "Running (1)") {
		t.Fatalf("expected non-authoritative source running row, got:\n%s", out)
	}
	if !strings.Contains(out, "Placing (1)") {
		t.Fatalf("expected authoritative target placing row, got:\n%s", out)
	}
	if !strings.Contains(out, "move source wi3656 → cool30 (non-authoritative)") {
		t.Fatalf("expected non-authoritative source suffix, got:\n%s", out)
	}
	if !strings.Contains(out, "move pending wi3656 → cool30") {
		t.Fatalf("expected active target move suffix, got:\n%s", out)
	}
	var sourceLine, targetLine string
	section := ""
	for _, line := range strings.Split(strings.TrimRight(out, "\n"), "\n") {
		plain := stripANSI(line)
		switch {
		case strings.HasPrefix(plain, "Running "):
			section = "running"
		case strings.HasPrefix(plain, "Placing "):
			section = "placing"
		case strings.Contains(plain, "wj2538"):
			if section == "running" {
				sourceLine = line
			} else if section == "placing" {
				targetLine = line
			}
		}
	}
	if sourceLine == "" || targetLine == "" {
		t.Fatalf("expected source and target rows, got:\n%s", stripANSI(out))
	}
	if !isVisibleDimLine(sourceLine) {
		t.Fatalf("expected source row to be dimmed, got %q", sourceLine)
	}
	if isVisibleDimLine(targetLine) {
		t.Fatalf("expected active target row to remain full contrast, got %q", targetLine)
	}
}

func TestRenderJobListGroupedStatusPlainWithOptions_DimsQueuedSourceMoveAttempt(t *testing.T) {
	oldProfile := lipgloss.ColorProfile()
	lipgloss.SetColorProfile(termenv.TrueColor)
	t.Cleanup(func() { lipgloss.SetColorProfile(oldProfile) })

	sourceLaunchID := int64(4434)
	targetLaunchID := int64(4449)
	sourceAttemptID := int64(20)
	targetAttemptID := int64(21)
	job := &db.Job{
		ID:          3702,
		Status:      db.StatusQueued,
		LaunchID:    &sourceLaunchID,
		LatestRunID: &sourceAttemptID,
		Project:     "role-encoding-injection",
		Description: "Multi-seed job",
	}
	out := renderJobListGroupedStatusPlainWithOptions([]*db.Job{job}, 0, groupedStatusRenderOptions{
		placementStatusByJob: map[int64]jobview.PlacementStatus{
			3702: {
				JobID:  3702,
				Bucket: jobview.BucketPlacing,
				Move: &jobview.MoveDisplay{
					IntentID:        1,
					State:           db.MoveIntentStateOpen,
					SourceAttemptID: &sourceAttemptID,
					TargetAttemptID: &targetAttemptID,
					SourceLabel:     "wi4434",
					TargetLabel:     "wi4449",
					Phase:           "waiting for destination acceptance",
					AttemptsByID: map[int64]db.JobAttempt{
						sourceAttemptID: {ID: sourceAttemptID, JobID: 3702, AttemptNumber: 1, LaunchID: &sourceLaunchID, Status: db.StatusQueued},
						targetAttemptID: {ID: targetAttemptID, JobID: 3702, AttemptNumber: 2, LaunchID: &targetLaunchID, Status: db.StatusQueued},
					},
				},
			},
		},
		now: time.Unix(10_000, 0),
	})
	if !strings.Contains(out, "Queued (1)") {
		t.Fatalf("expected pre-intent source row in Queued, got:\n%s", stripANSI(out))
	}
	if !strings.Contains(out, "Placing (1)") {
		t.Fatalf("expected active target row in Placing, got:\n%s", stripANSI(out))
	}
	var sourceLine, targetLine string
	section := ""
	for _, line := range strings.Split(strings.TrimRight(out, "\n"), "\n") {
		plain := stripANSI(line)
		switch {
		case strings.HasPrefix(plain, "Queued "):
			section = "queued"
		case strings.HasPrefix(plain, "Placing "):
			section = "placing"
		case strings.Contains(plain, "wj3702"):
			if section == "queued" {
				sourceLine = line
			} else if section == "placing" {
				targetLine = line
			}
		}
	}
	if sourceLine == "" || targetLine == "" {
		t.Fatalf("expected queued source and placing target rows, got:\n%s", stripANSI(out))
	}
	if !isVisibleDimLine(sourceLine) {
		t.Fatalf("expected queued source row to use visible dim styling, got %q", sourceLine)
	}
	if countSGRSequences(sourceLine) != 2 {
		t.Fatalf("expected dimmed source row to have one row-level style and reset, got %q", sourceLine)
	}
	if isVisibleDimLine(targetLine) {
		t.Fatalf("expected active target row to remain full contrast, got %q", targetLine)
	}
}

func TestRenderJobListGroupedStatusPlainWithOptions_OpenMoveWithoutSourceAttemptDoesNotDimLaunchingTarget(t *testing.T) {
	oldProfile := lipgloss.ColorProfile()
	lipgloss.SetColorProfile(termenv.TrueColor)
	t.Cleanup(func() { lipgloss.SetColorProfile(oldProfile) })

	targetLaunchID := int64(4923)
	targetAttemptID := int64(31)
	job := &db.Job{
		ID:          4270,
		Status:      db.StatusQueued,
		LaunchID:    &targetLaunchID,
		LatestRunID: &targetAttemptID,
		Project:     "llm-scheduler-baselines",
		Description: "SCORPIO integration",
	}
	out := renderJobListGroupedStatusPlainWithOptions([]*db.Job{job}, 0, groupedStatusRenderOptions{
		launchStatusByID: map[int64]string{targetLaunchID: db.LaunchStatusLaunching},
		placementStatusByJob: map[int64]jobview.PlacementStatus{
			4270: {
				JobID:  4270,
				Bucket: jobview.BucketPlacing,
				Move: &jobview.MoveDisplay{
					IntentID:        1,
					State:           db.MoveIntentStateOpen,
					TargetAttemptID: &targetAttemptID,
					SourceLabel:     "wi4919",
					TargetLabel:     "wi4923",
					Phase:           "waiting for destination acceptance",
					AttemptsByID: map[int64]db.JobAttempt{
						targetAttemptID: {
							ID:            targetAttemptID,
							JobID:         4270,
							AttemptNumber: 2,
							LaunchID:      &targetLaunchID,
							Status:        db.StatusQueued,
						},
					},
				},
			},
		},
		now: time.Unix(10_000, 0),
	})
	if strings.Contains(out, "Launching (") {
		t.Fatalf("did not expect missing source attempt to create a dim launching source row:\n%s", stripANSI(out))
	}
	if !strings.Contains(out, "Placing (1)") {
		t.Fatalf("expected active target row in Placing, got:\n%s", stripANSI(out))
	}
	for _, line := range strings.Split(strings.TrimRight(out, "\n"), "\n") {
		if strings.Contains(stripANSI(line), "wj4270") && isVisibleDimLine(line) {
			t.Fatalf("expected active target row to remain full contrast, got %q", line)
		}
	}
}

func TestRenderJobListGroupedStatusPlainWithOptions_OpenMoveSourceFallbackShowsQueuedNotUnplaced(t *testing.T) {
	targetLaunchID := int64(5043)
	targetAttemptID := int64(31)
	job := &db.Job{
		ID:          4420,
		Status:      db.StatusQueued,
		Project:     "adaptive-escalation",
		Description: "EXP-005 Phase 2",
	}
	out := renderJobListGroupedStatusPlainWithOptions([]*db.Job{job}, 0, groupedStatusRenderOptions{
		placementStatusByJob: map[int64]jobview.PlacementStatus{
			4420: {
				JobID:  4420,
				Bucket: jobview.BucketPlacing,
				Move: &jobview.MoveDisplay{
					IntentID:        1,
					State:           db.MoveIntentStateOpen,
					TargetAttemptID: &targetAttemptID,
					SourceLabel:     "wi5048",
					TargetLabel:     "wi5043",
					Phase:           "waiting for destination acceptance",
					AttemptsByID: map[int64]db.JobAttempt{
						targetAttemptID: {ID: targetAttemptID, JobID: 4420, AttemptNumber: 2, LaunchID: &targetLaunchID, Status: db.StatusQueued},
					},
				},
			},
		},
		now: time.Unix(10_000, 0),
	})
	plain := stripANSI(out)
	if !strings.Contains(plain, "Placing (1)") {
		t.Fatalf("expected active target row in Placing, got:\n%s", plain)
	}
	if !strings.Contains(plain, "Queued (1)") {
		t.Fatalf("expected source context row in Queued, got:\n%s", plain)
	}
	if strings.Contains(plain, "Unplaced (") {
		t.Fatalf("unanchored source context must not render as Unplaced:\n%s", plain)
	}
	if strings.Count(plain, "wj4420") != 2 {
		t.Fatalf("expected source and target rows for wj4420, got:\n%s", plain)
	}
	if !strings.Contains(plain, "move pending wi5048 → wi5043") {
		t.Fatalf("expected active move suffix, got:\n%s", plain)
	}
	if !strings.Contains(plain, "move source wi5048 → wi5043 (non-authoritative)") {
		t.Fatalf("expected source context move suffix, got:\n%s", plain)
	}
}

func TestRenderJobListGroupedStatusPlainWithOptions_OpenMoveWithoutSourceEndpointDoesNotDuplicate(t *testing.T) {
	targetLaunchID := int64(6204)
	targetAttemptID := int64(39425)
	job := &db.Job{
		ID:          5451,
		Status:      db.StatusQueued,
		Project:     "llm-performance-models",
		Description: "BNN targeted: 2xH100 TP2 matched cells",
	}
	out := renderJobListGroupedStatusPlainWithOptions([]*db.Job{job}, 0, groupedStatusRenderOptions{
		placementStatusByJob: map[int64]jobview.PlacementStatus{
			5451: {
				JobID:  5451,
				Bucket: jobview.BucketPlacing,
				Move: &jobview.MoveDisplay{
					IntentID:        1086,
					State:           db.MoveIntentStateOpen,
					TargetAttemptID: &targetAttemptID,
					TargetLabel:     "wi6204",
					Phase:           "waiting for destination acceptance",
					AttemptsByID: map[int64]db.JobAttempt{
						targetAttemptID: {ID: targetAttemptID, JobID: 5451, AttemptNumber: 3, LaunchID: &targetLaunchID, Status: db.StatusQueued},
					},
				},
			},
		},
		now: time.Unix(10_000, 0),
	})
	plain := stripANSI(out)
	if !strings.Contains(plain, "Placing (1)") {
		t.Fatalf("expected active target row in Placing, got:\n%s", plain)
	}
	if strings.Contains(plain, "Queued (") || strings.Contains(plain, "Unplaced (") {
		t.Fatalf("source-less move must not invent queued/unplaced source row:\n%s", plain)
	}
	if strings.Count(plain, "wj5451") != 1 {
		t.Fatalf("expected one row for wj5451, got:\n%s", plain)
	}
}

func TestRenderJobListGroupedStatusPlainWithOptions_TerminalTargetAttemptStillShowsPlacingMove(t *testing.T) {
	sourceLaunchID := int64(5001)
	targetLaunchID := int64(5003)
	sourceAttemptID := int64(36855)
	targetAttemptID := int64(36857)
	job := &db.Job{
		ID:          4333,
		Status:      db.StatusQueued,
		Project:     "adjective-order",
		Description: "EXP-059 rental duplicate",
	}
	out := renderJobListGroupedStatusPlainWithOptions([]*db.Job{job}, 0, groupedStatusRenderOptions{
		placementStatusByJob: map[int64]jobview.PlacementStatus{
			4333: {
				JobID:  4333,
				Bucket: jobview.BucketPlacing,
				Move: &jobview.MoveDisplay{
					IntentID:         531,
					State:            db.MoveIntentStateOpen,
					SourceAttemptID:  &sourceAttemptID,
					TargetAttemptID:  &targetAttemptID,
					SourceLabel:      "wi5001",
					TargetLabel:      "wi5003",
					SourceLaunchDead: true,
					AttemptsByID: map[int64]db.JobAttempt{
						sourceAttemptID: {
							ID:            sourceAttemptID,
							JobID:         4333,
							AttemptNumber: 2,
							LaunchID:      &sourceLaunchID,
							Status:        db.StatusCanceled,
							EndTime:       testInt64Ptr(9_000),
							CloudOutcome:  db.AttemptOutcomeOrphaned,
						},
						targetAttemptID: {
							ID:            targetAttemptID,
							JobID:         4333,
							AttemptNumber: 3,
							LaunchID:      &targetLaunchID,
							Status:        db.StatusCanceled,
							EndTime:       testInt64Ptr(9_000),
						},
					},
				},
			},
		},
		launchStatusByID: map[int64]string{
			sourceLaunchID: db.LaunchStatusFailed,
			targetLaunchID: db.LaunchStatusRunning,
		},
		now: time.Unix(10_000, 0),
	})
	plain := stripANSI(out)
	if !strings.Contains(plain, "Placing (1)") {
		t.Fatalf("expected active target row in Placing, got:\n%s", plain)
	}
	if strings.Contains(plain, "Queued (") {
		t.Fatalf("failed source instance should suppress source context row, got:\n%s", plain)
	}
	if strings.Contains(plain, "Unplaced (") {
		t.Fatalf("move source context should not appear under Unplaced, got:\n%s", plain)
	}
	// The section is titled by its contents when homogeneous, so check
	// every title it can take.
	for _, title := range []string{"Killed/Canceled (", "Killed (", "Canceled (", "Skipped ("} {
		if strings.Contains(plain, title) {
			t.Fatalf("infra-closed move rows should not appear under %s, got:\n%s", strings.TrimSuffix(title, " ("), plain)
		}
	}
	if !strings.Contains(plain, "move pending wi5001 → wi5003") {
		t.Fatalf("expected active target move suffix, got:\n%s", plain)
	}
}

func TestRenderJobListGroupedStatusPlainWithOptions_DimsFallbackMoveRowsAfterTruncation(t *testing.T) {
	oldProfile := lipgloss.ColorProfile()
	lipgloss.SetColorProfile(termenv.TrueColor)
	t.Cleanup(func() { lipgloss.SetColorProfile(oldProfile) })

	targetLaunchID := int64(3737)
	targetAttemptID := int64(11)
	job := &db.Job{
		ID:                 2921,
		Status:             db.StatusQueued,
		Project:            "llm-perf-models",
		Description:        "EXP-037 #7 CAP long description",
		QueueBlockedReason: "run-rate target exceeded",
	}
	out := renderJobListGroupedStatusPlainWithOptions([]*db.Job{job}, 72, groupedStatusRenderOptions{
		placementStatusByJob: map[int64]jobview.PlacementStatus{
			2921: {
				JobID:  2921,
				Bucket: jobview.BucketPlacing,
				Move: &jobview.MoveDisplay{
					IntentID:        1,
					State:           db.MoveIntentStateOpen,
					TargetAttemptID: &targetAttemptID,
					SourceLabel:     "wi3700",
					TargetLabel:     "wi3737",
					Phase:           "waiting for destination acceptance",
					AttemptsByID: map[int64]db.JobAttempt{
						targetAttemptID: {
							ID:            targetAttemptID,
							JobID:         2921,
							AttemptNumber: 2,
							LaunchID:      &targetLaunchID,
							Status:        db.StatusQueued,
						},
					},
				},
			},
		},
		now: time.Unix(10_000, 0),
	})
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	var blockedLine, fallbackLine, placingLine string
	section := ""
	for _, line := range lines {
		plain := stripANSI(line)
		switch {
		case strings.HasPrefix(plain, "Queued "):
			section = "queued"
		case strings.HasPrefix(plain, "Unplaced "):
			section = "fallback"
		case strings.HasPrefix(plain, "Placing "):
			section = "placing"
		case strings.Contains(plain, "blocked: run-rate target exceeded"):
			blockedLine = line
		case (section == "queued" || section == "fallback") && strings.Contains(plain, "wj2921"):
			fallbackLine = line
		case section == "placing" && strings.Contains(plain, "wj2921"):
			placingLine = line
		}
	}
	if blockedLine == "" || fallbackLine == "" || placingLine == "" {
		t.Fatalf("expected blocked, fallback, and placing rows, got:\n%s", stripANSI(out))
	}
	if blockedLine == stripANSI(blockedLine) {
		t.Fatalf("expected fallback blocked header to be styled dim, got %q", blockedLine)
	}
	if fallbackLine == stripANSI(fallbackLine) {
		t.Fatalf("expected fallback row to be styled dim after truncation, got %q", fallbackLine)
	}
	if isVisibleDimLine(placingLine) {
		t.Fatalf("expected active placing row to remain full contrast, got %q", placingLine)
	}
}

func TestRenderSelectedGroupedRowPreservesMoveDim(t *testing.T) {
	oldProfile := lipgloss.ColorProfile()
	lipgloss.SetColorProfile(termenv.TrueColor)
	t.Cleanup(func() { lipgloss.SetColorProfile(oldProfile) })

	line := moveAttemptDimStyle.Render("- wj4111 — move target wi4817 → wi4821")
	got := renderSelectedGroupedRow(line, &db.Job{ID: 4111, DisplayMoveDim: true}, 80)
	if !isVisibleDimLine(got) {
		t.Fatalf("selected non-authoritative move row lost dim styling: %q", got)
	}

	active := renderSelectedGroupedRow("- wj4111 — move pending wi4817 → wi4821", &db.Job{ID: 4111}, 80)
	if isVisibleDimLine(active) {
		t.Fatalf("selected active move row should not be dimmed: %q", active)
	}
}

func isVisibleDimLine(line string) bool {
	hasFaint := false
	hasForeground := false
	rest := line
	for {
		start := strings.Index(rest, "\x1b[")
		if start < 0 {
			break
		}
		rest = rest[start+2:]
		end := strings.IndexByte(rest, 'm')
		if end < 0 {
			break
		}
		params := strings.Split(rest[:end], ";")
		for i := 0; i < len(params); i++ {
			if params[i] == "2" {
				hasFaint = true
			}
			if params[i] == "38" {
				hasForeground = true
			}
		}
		rest = rest[end+1:]
	}
	return hasFaint && hasForeground && line != stripANSI(line)
}

func countSGRSequences(line string) int {
	count := 0
	rest := line
	for {
		start := strings.Index(rest, "\x1b[")
		if start < 0 {
			return count
		}
		rest = rest[start+2:]
		end := strings.IndexByte(rest, 'm')
		if end < 0 {
			return count
		}
		count++
		rest = rest[end+1:]
	}
}

func failedInstanceRowText(rows []groupedStatusRow) string {
	parts := make([]string, 0, len(rows))
	for _, r := range rows {
		parts = append(parts, stripANSI(r.text))
	}
	return strings.Join(parts, "\n")
}

func TestAppendRecentFailedInstanceRows_NilOrEmptyEmitsNothing(t *testing.T) {
	now := time.Unix(10_000, 0)
	if got := appendRecentFailedInstanceRows(nil, nil, 0, 0, now); got != nil {
		t.Fatalf("nil failures should produce no rows, got %d", len(got))
	}
	empty := &recentFailedInstances{items: nil}
	if got := appendRecentFailedInstanceRows(nil, empty, 0, 0, now); got != nil {
		t.Fatalf("empty items should produce no rows, got %d", len(got))
	}
}

func TestAppendRecentFailedInstanceRows_FiltersNormalTerminationsAndClassifies(t *testing.T) {
	now := time.Unix(10_000, 0)
	failures := &recentFailedInstances{
		items: []*db.Launch{
			nil,
			{
				ID:                100,
				Status:            db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonUnknown,
				TerminationDetail: "provider dead",
				EndedAt:           testInt64Ptr(9_500),
			},
			{
				ID:                101,
				Status:            db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonUnknown,
				TerminationDetail: "provider dead",
				EndedAt:           testInt64Ptr(9_600),
			},
			{
				ID:                102,
				Status:            db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonJobFailure,
				TerminationDetail: "job failed",
				EndedAt:           testInt64Ptr(9_700),
			},
		},
		// 100 has no job outcome — a dud. 101's job completed — a recovered
		// series. 102 is a normal job failure and is filtered out.
		jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{
			101: {JobID: 1, Status: db.StatusCompleted},
		},
	}

	out := stripANSI(renderJobListGroupedStatusPlainAt(nil, 0, nil, nil, nil, nil, failures, now))
	for _, want := range []string{
		"Recent failed instances — last 8m (2)",
		"1 recovered · 1 dud — last 8m",
		"recovered (1) — 6m ago",
		"dud (1) — 8m ago",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in output:\n%s", want, out)
		}
	}
	if strings.Contains(out, "(0)") {
		t.Fatalf("header used a stale zero count:\n%s", out)
	}
	if strings.Contains(out, "job failed") {
		t.Fatalf("normal job failure should be hidden:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlainAt_RecentFailedInstancesSection(t *testing.T) {
	now := time.Unix(10_000, 0)
	failures := &recentFailedInstances{
		items: []*db.Launch{
			{
				ID:                100,
				Status:            db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonProviderFailure,
				TerminationDetail: "container exit 1",
				EndedAt:           testInt64Ptr(9_400),
			},
			{
				ID:                101,
				Status:            db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonProviderFailure,
				TerminationDetail: "ssh handshake refused",
				EndedAt:           testInt64Ptr(9_500),
			},
			{
				ID:                102,
				Status:            db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonBootstrapTimeout,
				TerminationDetail: "agent never reached ready",
				EndedAt:           testInt64Ptr(9_600),
			},
		},
		projectByLaunchID: map[int64]string{100: "augur", 101: "augur", 102: "augur"},
		jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{
			100: {JobID: 1, Status: db.StatusFailed},
			101: {JobID: 2, Status: db.StatusRunning},
			102: {JobID: 3, Status: db.StatusQueued},
		},
	}

	out := stripANSI(renderJobListGroupedStatusPlainAt(nil, 0, nil, nil, nil, nil, failures, now))

	for _, want := range []string{
		"Recent failed instances — last 10m (3)",
		"1 failed · 1 awaiting placement · 1 replaced/running — last 10m",
		"failed (1) — 10m ago",
		"awaiting placement (1) — 6m ago",
		"replaced/running (1) — 8m ago",
		"container exit 1",
		"agent never reached ready",
		// A replaced/running series annotates the row so the user knows work continues.
		"ssh handshake refused, relaunching",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in output:\n%s", want, out)
		}
	}
}

func TestAppendRecentFailedInstanceRows_RendersAllBuckets(t *testing.T) {
	now := time.Unix(10_000, 0)
	failures := &recentFailedInstances{
		items: []*db.Launch{
			{ID: 400, Status: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonProviderFailure, TerminationDetail: "boom", EndedAt: testInt64Ptr(9_700)},
			{ID: 401, Status: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonProviderFailure, TerminationDetail: "transient", EndedAt: testInt64Ptr(9_600)},
			{ID: 402, Status: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonProviderFailure, TerminationDetail: "transient", EndedAt: testInt64Ptr(9_500)},
			{ID: 403, Status: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonInfraFailure, TerminationDetail: "no agent", EndedAt: testInt64Ptr(9_400)},
		},
		jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{
			400: {JobID: 1, Status: db.StatusFailed},
			401: {JobID: 2, Status: db.StatusCompleted},
			402: {JobID: 3, Status: db.StatusCompleted},
			// 403 has no job outcome — a dud.
		},
	}

	// The plain (non-interactive) section renders every bucket in full, with no
	// disclosure markers — the interactive fold now lives in the footer instead.
	out := failedInstanceRowText(appendRecentFailedInstanceRows(nil, failures, 0, 0, now))
	for _, want := range []string{
		"Recent failed instances",
		"1 failed · 2 recovered · 1 dud",
		"failed (1)", "recovered (2)", "dud (1)",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("plain section should render %q:\n%s", want, out)
		}
	}
	for _, marker := range []string{"▸", "▾"} {
		if strings.Contains(out, marker) {
			t.Fatalf("plain section should carry no disclosure markers, found %q:\n%s", marker, out)
		}
	}
}

func TestAppendRecentFailedInstanceRows_ChainTerminalOverridesJobStatus(t *testing.T) {
	now := time.Unix(10_000, 0)
	failures := &recentFailedInstances{
		items: []*db.Launch{
			{ID: 500, Status: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonProviderFailure, TerminationDetail: "x", EndedAt: testInt64Ptr(9_600)},
			{ID: 501, Status: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonProviderFailure, TerminationDetail: "y", EndedAt: testInt64Ptr(9_500)},
		},
		// Both jobs are currently queued, but the relaunch chain's terminal
		// launch is authoritative: a live successor ⇒ replaced/running, a completed
		// successor ⇒ recovered.
		jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{
			500: {JobID: 1, Status: db.StatusQueued},
			501: {JobID: 2, Status: db.StatusQueued},
		},
		chainTerminalByLaunchID: map[int64]string{
			500: db.LaunchStatusRunning,
			501: db.LaunchStatusCompleted,
		},
	}

	out := stripANSI(renderJobListGroupedStatusPlainAt(nil, 0, nil, nil, nil, nil, failures, now))
	for _, want := range []string{"replaced/running (1)", "recovered (1)"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in output:\n%s", want, out)
		}
	}
	if strings.Contains(out, "awaiting placement") {
		t.Fatalf("chain terminal status should override the queued job status:\n%s", out)
	}
}

func TestAppendRecentFailedInstanceRows_OutcomesClusterAndCost(t *testing.T) {
	now := time.Unix(10_000, 0)
	failures := &recentFailedInstances{
		items: []*db.Launch{
			{
				ID:                 300,
				Status:             db.LaunchStatusFailed,
				Provider:           "vastai",
				ProviderInstanceID: "provider-300",
				TerminationReason:  db.TerminationReasonInfraFailure,
				TerminationDetail:  "provider instance stuck in loading",
				EndedAt:            testInt64Ptr(9_700),
				ActualSpendCents:   11,
			},
			{
				ID:                 301,
				Status:             db.LaunchStatusFailed,
				Provider:           "vastai",
				ProviderInstanceID: "provider-301",
				TerminationReason:  db.TerminationReasonInfraFailure,
				TerminationDetail:  "dud provider: no agent activity",
				EndedAt:            testInt64Ptr(9_600),
				ActualSpendCents:   20,
			},
			{
				ID:                 302,
				Status:             db.LaunchStatusFailed,
				Provider:           "vastai",
				ProviderInstanceID: "provider-302",
				TerminationReason:  db.TerminationReasonProviderFailure,
				TerminationDetail:  "container exit 1",
				EndedAt:            testInt64Ptr(9_500),
			},
		},
		jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{
			300: {JobID: 1, Status: db.StatusQueued},
			// 301 has no job outcome — a dud.
			302: {JobID: 2, Status: db.StatusCompleted},
		},
	}

	out := stripANSI(renderJobListGroupedStatusPlainAt(nil, 0, nil, nil, nil, nil, failures, now))
	for _, want := range []string{
		"Recent failed instances — last 8m (3)",
		"1 awaiting placement · 1 recovered · 1 dud — last 8m · $0.31 wasted",
		"⚠ clustered failures — common factor: provider vastai",
		"awaiting placement (1)",
		"recovered (1)",
		"dud (1)",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in output:\n%s", want, out)
		}
	}
}

func TestBuildInstanceHealthFooter(t *testing.T) {
	now := time.Unix(10_000, 0)
	line := func(v instanceHealthFooterView) string {
		if len(v.lines) != 1 {
			t.Fatalf("expected exactly one footer line, got %d", len(v.lines))
		}
		return stripANSI(v.lines[0])
	}

	t.Run("quiet renders nothing", func(t *testing.T) {
		if v := buildInstanceHealthFooter(nil, 120, now); len(v.lines) != 0 {
			t.Fatalf("expected empty footer, got %+v", v)
		}
	})

	t.Run("abnormal not clustered is one warning line", func(t *testing.T) {
		failures := &recentFailedInstances{
			items: []*db.Launch{
				{ID: 1, Status: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonInfraFailure, TerminationDetail: "no agent", EndedAt: testInt64Ptr(9_700), ActualSpendCents: 37},
			},
			jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{1: {JobID: 1, Status: db.StatusFailed}},
		}
		out := line(buildInstanceHealthFooter(failures, 120, now))
		for _, want := range []string{"Launch failures: 1 failed", "latest 5m ago", "$0.37 wasted", "(f:instance failures)"} {
			if !strings.Contains(out, want) {
				t.Fatalf("footer line missing %q:\n%s", want, out)
			}
		}
		if strings.Contains(out, "⚠") {
			t.Fatalf("footer line should not render a warning icon:\n%s", out)
		}
		// The breakdown detail lives in the overlay, not the footer.
		if strings.Contains(out, "recovered") || strings.Contains(out, "[f]") {
			t.Fatalf("footer line should not carry expansion detail:\n%s", out)
		}
	})

	t.Run("fully recovered is calm", func(t *testing.T) {
		failures := &recentFailedInstances{
			items: []*db.Launch{
				{ID: 1, Status: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonProviderFailure, TerminationDetail: "x", EndedAt: testInt64Ptr(9_700)},
				{ID: 2, Status: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonProviderFailure, TerminationDetail: "y", EndedAt: testInt64Ptr(9_600)},
			},
			jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{
				1: {JobID: 1, Status: db.StatusCompleted},
				2: {JobID: 2, Status: db.StatusCompleted},
			},
		}
		out := line(buildInstanceHealthFooter(failures, 120, now))
		if strings.Contains(out, "⚠") {
			t.Fatalf("recovered-only footer should not warn:\n%s", out)
		}
		if !strings.Contains(out, "2 instances recovered") {
			t.Fatalf("recovered-only footer should report recovery:\n%s", out)
		}
	})

	t.Run("clustered is one line with no warning icon", func(t *testing.T) {
		failures := &recentFailedInstances{
			items: []*db.Launch{
				{ID: 1, Status: db.LaunchStatusFailed, Provider: "vastai", ProviderInstanceID: "provider-1", TerminationReason: db.TerminationReasonInfraFailure, TerminationDetail: "a", EndedAt: testInt64Ptr(9_700), ActualSpendCents: 11},
				{ID: 2, Status: db.LaunchStatusFailed, Provider: "vastai", ProviderInstanceID: "provider-2", TerminationReason: db.TerminationReasonInfraFailure, TerminationDetail: "b", EndedAt: testInt64Ptr(9_600), ActualSpendCents: 20},
				{ID: 3, Status: db.LaunchStatusFailed, Provider: "vastai", ProviderInstanceID: "provider-3", TerminationReason: db.TerminationReasonInfraFailure, TerminationDetail: "c", EndedAt: testInt64Ptr(9_500)},
			},
			jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{
				1: {JobID: 1, Status: db.StatusFailed},
				2: {JobID: 2, Status: db.StatusFailed},
				3: {JobID: 3, Status: db.StatusFailed},
			},
		}
		out := line(buildInstanceHealthFooter(failures, 160, now))
		if strings.Contains(out, "⚠") {
			t.Fatalf("clustered line should carry no warning icon (colour conveys severity):\n%s", out)
		}
		for _, want := range []string{"Clustered instance failures", "provider vastai", "(3)", "latest 5m ago", "$0.31 wasted", "(f:instance failures)"} {
			if !strings.Contains(out, want) {
				t.Fatalf("clustered footer line missing %q:\n%s", want, out)
			}
		}
	})
}

func TestSummaryHasUnresolved(t *testing.T) {
	now := time.Unix(10_000, 0)
	failed := func(id int64) *db.Launch {
		return &db.Launch{ID: id, Status: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonInfraFailure, TerminationDetail: "x", EndedAt: testInt64Ptr(9_500)}
	}
	summary := func(items []*db.Launch, outcomes map[int64]db.LaunchJobOutcome) recentFailedInstanceSummary {
		return summarizeRecentFailedInstances(&recentFailedInstances{items: items, jobOutcomeByLaunchID: outcomes}, now)
	}

	t.Run("a failed job is unresolved", func(t *testing.T) {
		s := summary([]*db.Launch{failed(1)}, map[int64]db.LaunchJobOutcome{1: {JobID: 1, Status: db.StatusFailed}})
		if !s.hasUnresolved() {
			t.Fatal("a failed job should be unresolved")
		}
	})

	t.Run("a dud (instance never ran a job) is unresolved", func(t *testing.T) {
		s := summary([]*db.Launch{failed(1)}, nil)
		if !s.hasUnresolved() {
			t.Fatal("a dud should be unresolved")
		}
	})

	t.Run("all chains recovered to a running launch is resolved", func(t *testing.T) {
		s := summary([]*db.Launch{failed(1), failed(2)}, map[int64]db.LaunchJobOutcome{
			1: {JobID: 1, Status: db.StatusCompleted},
			2: {JobID: 2, Status: db.StatusRunning},
		})
		if s.hasUnresolved() {
			t.Fatal("all-recovered failures should be resolved")
		}
	})
}

// TestAppendRecentFailedInstanceRows_ProviderTimeoutDoesNotCluster ensures
// that transient provider CLI/API timeouts are excluded from the
// clustered-failures banner. A slow vast.ai API hour produces many
// provider_timeout rows; they must still appear in the recent-failed table
// (so cost/postmortem accounting works), but they must not drive the banner
// to flag "common factor: provider vastai" — that signal is reserved for
// real systemic provider trouble.
func TestAppendRecentFailedInstanceRows_ProviderTimeoutDoesNotCluster(t *testing.T) {
	now := time.Unix(10_000, 0)
	failures := &recentFailedInstances{
		items: []*db.Launch{
			{
				ID:                400,
				Status:            db.LaunchStatusFailed,
				Provider:          "vastai",
				TerminationReason: db.TerminationReasonProviderTimeout,
				TerminationDetail: "instance creation failed: create instance: provider command timed out: vastai create instance 30s",
				EndedAt:           testInt64Ptr(9_700),
			},
			{
				ID:                401,
				Status:            db.LaunchStatusFailed,
				Provider:          "vastai",
				TerminationReason: db.TerminationReasonProviderTimeout,
				TerminationDetail: "instance creation failed: attach SSH key to instance 37326566: attach ssh: provider command timed out",
				EndedAt:           testInt64Ptr(9_650),
			},
			{
				ID:                402,
				Status:            db.LaunchStatusFailed,
				Provider:          "vastai",
				TerminationReason: db.TerminationReasonProviderTimeout,
				TerminationDetail: "instance creation failed: create instance: provider command timed out: vastai create instance 30s",
				EndedAt:           testInt64Ptr(9_600),
			},
		},
		jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{
			400: {JobID: 1, Status: db.StatusQueued},
			401: {JobID: 2, Status: db.StatusQueued},
			402: {JobID: 3, Status: db.StatusQueued},
		},
	}

	out := stripANSI(renderJobListGroupedStatusPlainAt(nil, 0, nil, nil, nil, nil, failures, now))

	// Rows must still appear in the table — only the cluster signal is suppressed.
	if !strings.Contains(out, "Recent failed instances") {
		t.Fatalf("expected recent failed instances section, got:\n%s", out)
	}
	if strings.Contains(out, "clustered failures") {
		t.Fatalf("provider_timeout failures must not trigger clustered-failures banner; output:\n%s", out)
	}
}

// TestAppendRecentFailedInstanceRows_PreProviderFailuresDoNotCluster ensures
// launch bookkeeping rows created before provider creation do not masquerade
// as evidence of a provider-wide instance failure.
func TestAppendRecentFailedInstanceRows_PreProviderFailuresDoNotCluster(t *testing.T) {
	now := time.Unix(10_000, 0)
	failures := &recentFailedInstances{
		items: []*db.Launch{
			{ID: 600, Status: db.LaunchStatusFailed, Provider: "runpod", TerminationReason: db.TerminationReasonInfraFailure, TerminationDetail: "cloud needs resolution failed", EndedAt: testInt64Ptr(9_700)},
			{ID: 601, Status: db.LaunchStatusFailed, Provider: "runpod", TerminationReason: db.TerminationReasonInfraFailure, TerminationDetail: "cloud needs resolution failed", EndedAt: testInt64Ptr(9_650)},
			{ID: 602, Status: db.LaunchStatusFailed, Provider: "runpod", TerminationReason: db.TerminationReasonInfraFailure, TerminationDetail: "cloud needs resolution failed", EndedAt: testInt64Ptr(9_600)},
		},
		jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{
			600: {JobID: 1, Status: db.StatusQueued},
			601: {JobID: 1, Status: db.StatusQueued},
			602: {JobID: 1, Status: db.StatusQueued},
		},
	}

	out := stripANSI(renderJobListGroupedStatusPlainAt(nil, 0, nil, nil, nil, nil, failures, now))
	if !strings.Contains(out, "Recent failed instances") {
		t.Fatalf("pre-provider failures must remain visible in the failure history:\n%s", out)
	}
	if strings.Contains(out, "clustered failures") {
		t.Fatalf("pre-provider failures must not drive a provider cluster:\n%s", out)
	}
}

// TestAppendRecentFailedInstanceRows_RealFailuresStillClusterWhenMixedWithTimeouts
// confirms the filter is narrow: a mix of provider_timeout and real
// infra_failure rows should still surface a cluster on the genuine failures
// alone (when ≥3 of them share a factor). This guards against
// over-aggressive filtering swallowing legitimate clustering signals.
func TestAppendRecentFailedInstanceRows_RealFailuresStillClusterWhenMixedWithTimeouts(t *testing.T) {
	now := time.Unix(10_000, 0)
	failures := &recentFailedInstances{
		items: []*db.Launch{
			// 3 real infra failures on vastai → should cluster.
			{ID: 500, Status: db.LaunchStatusFailed, Provider: "vastai", ProviderInstanceID: "provider-500", TerminationReason: db.TerminationReasonInfraFailure, EndedAt: testInt64Ptr(9_700)},
			{ID: 501, Status: db.LaunchStatusFailed, Provider: "vastai", ProviderInstanceID: "provider-501", TerminationReason: db.TerminationReasonInfraFailure, EndedAt: testInt64Ptr(9_650)},
			{ID: 502, Status: db.LaunchStatusFailed, Provider: "vastai", ProviderInstanceID: "provider-502", TerminationReason: db.TerminationReasonProviderFailure, EndedAt: testInt64Ptr(9_600)},
			// 2 timeouts mixed in — must not dilute the cluster.
			{ID: 503, Status: db.LaunchStatusFailed, Provider: "runpod", TerminationReason: db.TerminationReasonProviderTimeout, EndedAt: testInt64Ptr(9_550)},
			{ID: 504, Status: db.LaunchStatusFailed, Provider: "runpod", TerminationReason: db.TerminationReasonProviderTimeout, EndedAt: testInt64Ptr(9_500)},
		},
		jobOutcomeByLaunchID: map[int64]db.LaunchJobOutcome{
			500: {JobID: 1, Status: db.StatusQueued},
			501: {JobID: 2, Status: db.StatusQueued},
			502: {JobID: 3, Status: db.StatusQueued},
			503: {JobID: 4, Status: db.StatusQueued},
			504: {JobID: 5, Status: db.StatusQueued},
		},
	}

	out := stripANSI(renderJobListGroupedStatusPlainAt(nil, 0, nil, nil, nil, nil, failures, now))
	if !strings.Contains(out, "clustered failures — common factor: provider vastai") {
		t.Fatalf("expected vastai cluster banner from real failures, got:\n%s", out)
	}
}

func TestStripContractRef(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "trailing contract reference removed",
			in:   "machine busy: provider rejected request (contract 37151723)",
			want: "machine busy: provider rejected request",
		},
		{
			name: "inline contract reference removed",
			in:   "rejected (contract 5) by provider",
			want: "rejected by provider",
		},
		{
			name: "reason without a contract reference is unchanged",
			in:   "no offers available",
			want: "no offers available",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := blockreason.StripContractRef(tc.in); got != tc.want {
				t.Fatalf("StripContractRef(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// The killed/canceled section merges killed, canceled, and skipped jobs.
// When every job shares one status the header names it and rows carry no
// status suffix; a mixed section keeps the combined title and per-row words.
func TestRenderJobListGroupedStatusPlainAt_KilledCanceledHomogeneousTitle(t *testing.T) {
	now := time.Unix(5_000, 0)
	mk := func(id int64, status string) *db.Job {
		return &db.Job{ID: id, Status: status, Project: "proj", Description: fmt.Sprintf("job %d", id)}
	}

	out := stripANSI(renderJobListGroupedStatusPlainAt([]*db.Job{mk(1, db.StatusKilled), mk(2, db.StatusKilled)}, 0, nil, nil, nil, nil, nil, now))
	if !strings.Contains(out, "Killed (2)") {
		t.Fatalf("homogeneous killed section should be titled Killed (2):\n%s", out)
	}
	if strings.Contains(out, "Killed/Canceled") {
		t.Fatalf("homogeneous section should not use the combined title:\n%s", out)
	}
	if !strings.Contains(out, "  wj1  proj  job 1") || strings.Contains(out, "  wj1  proj  job 1  killed") {
		t.Fatalf("homogeneous killed row should carry no status suffix:\n%s", out)
	}

	out = stripANSI(renderJobListGroupedStatusPlainAt([]*db.Job{mk(1, db.StatusKilled), mk(2, db.StatusCanceled)}, 0, nil, nil, nil, nil, nil, now))
	if !strings.Contains(out, "Killed/Canceled (2)") {
		t.Fatalf("mixed section should keep the combined title:\n%s", out)
	}
	if !strings.Contains(out, "  wj1  proj  job 1  killed") || !strings.Contains(out, "  wj2  proj  job 2  canceled") {
		t.Fatalf("mixed section rows should carry per-row status words:\n%s", out)
	}

	out = stripANSI(renderJobListGroupedStatusPlainAt([]*db.Job{mk(1, db.StatusSkipped)}, 0, nil, nil, nil, nil, nil, now))
	if !strings.Contains(out, "Skipped (1)") {
		t.Fatalf("homogeneous skipped section should be titled Skipped (1):\n%s", out)
	}
}

// A completed-with-nonzero-exit job lands in the Failed section but is not
// an ordinary failure: the row must keep the explicit "completed (exit N)"
// outcome so the exit code is not lost with the redundant status word.
func TestRenderJobListGroupedStatusPlainAt_FailedExitRowKeepsCompletedExitSuffix(t *testing.T) {
	now := time.Unix(5_000, 0)
	end := int64(4_940)
	jobs := []*db.Job{{
		ID:          77,
		Status:      db.StatusCompleted,
		Project:     "proj",
		Description: "exit one",
		EndTime:     &end,
		ExitCode:    testIntPtr(1),
	}}

	out := stripANSI(renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now))
	if !strings.Contains(out, "Failed (1)") {
		t.Fatalf("nonzero-exit completion should land in the Failed section:\n%s", out)
	}
	if !strings.Contains(out, "  wj77  proj  exit one  1m ago · completed (exit 1)") {
		t.Fatalf("failed-exit row should keep the completed (exit 1) suffix:\n%s", out)
	}
}

// The Failed section is triage: newest end time first, falling back to job
// ID descending when the end time is missing or equal.
func TestRenderJobListGroupedStatusPlainAt_FailedSectionOrdersNewestFirst(t *testing.T) {
	now := time.Unix(5_000, 0)
	mk := func(id, end int64) *db.Job {
		return &db.Job{ID: id, Status: db.StatusFailed, Project: "proj", Description: fmt.Sprintf("f%d", id), EndTime: testInt64Ptr(end)}
	}

	out := stripANSI(renderJobListGroupedStatusPlainAt([]*db.Job{mk(1, 4_800), mk(2, 4_900), mk(3, 0)}, 0, nil, nil, nil, nil, nil, now))
	i1, i2, i3 := strings.Index(out, "wj1"), strings.Index(out, "wj2"), strings.Index(out, "wj3")
	if !(i2 >= 0 && i2 < i1 && i1 < i3) {
		t.Fatalf("failed section should order newest end time first, then missing end time last:\n%s", out)
	}

	// Equal end times fall back to job ID descending.
	out = stripANSI(renderJobListGroupedStatusPlainAt([]*db.Job{mk(4, 4_900), mk(2, 4_900)}, 0, nil, nil, nil, nil, nil, now))
	if strings.Index(out, "wj4") > strings.Index(out, "wj2") {
		t.Fatalf("equal end times should order by job ID descending:\n%s", out)
	}
}

// Interactive bucket headers sit at column 2 (one level in from the section
// header at column 0) and always carry a job count, even for a single job.
func TestGroupedStatusBucketHeaderSitsAtColumnTwoWithSingleJobCount(t *testing.T) {
	now := time.Unix(5_000, 0)
	jobs := []*db.Job{{
		ID:                 88,
		Status:             db.StatusQueued,
		Project:            "proj",
		Description:        "blocked one",
		CreatedAt:          4_400,
		QueueBlockedReason: "no offers",
	}}

	rows := buildGroupedStatusRowsWithOptions(jobs, 120, groupedStatusRenderOptions{
		now:         now,
		interactive: true,
	})
	var sectionHeader, bucketHeader, jobRow string
	for _, row := range rows {
		switch {
		case row.isHeader:
			sectionHeader = stripANSI(row.text)
		case row.isBlocked:
			bucketHeader = stripANSI(row.text)
		case row.job != nil:
			jobRow = stripANSI(row.text)
		}
	}
	if sectionHeader != "▾ Unplaced (1)" {
		t.Fatalf("section header = %q, want marker at column 0", sectionHeader)
	}
	if bucketHeader != "  ▾ blocked: no offers — 1 job" {
		t.Fatalf("bucket header = %q, want marker at column 2 with a single-job count", bucketHeader)
	}
	if !strings.HasPrefix(jobRow, "      wj88") {
		t.Fatalf("bucket member row = %q, want it indented to column 4 (ID at column 6 after the glyph slot)", jobRow)
	}
}

// Row layout: no leading "- " bullet and no " — " separator anywhere in a
// job row — IDs, project, description, and suffixes are separated by spaces
// and " · " alone.
func TestGroupedStatusJobRowHasNoBulletOrEmDashSeparators(t *testing.T) {
	now := time.Unix(5_000, 0)
	end := int64(4_940)
	jobs := []*db.Job{
		{ID: 91, Status: db.StatusRunning, Host: "cool30", Project: "proj", Description: "running job", StartTime: 4_400},
		{ID: 92, Status: db.StatusCompleted, Project: "proj", Description: "done job", EndTime: &end, ExitCode: testIntPtr(0)},
		{ID: 93, Status: db.StatusCompleted, Project: "proj", Description: "exit job", EndTime: &end, ExitCode: testIntPtr(3)},
		{ID: 94, Status: db.StatusKilled, Project: "proj", Description: "killed job"},
	}

	out := stripANSI(renderJobListGroupedStatusPlainAt(jobs, 120, nil, nil, nil, nil, nil, now))
	for _, line := range strings.Split(out, "\n") {
		if !strings.Contains(line, "wj9") {
			continue
		}
		if strings.Contains(line, "- ") || strings.Contains(line, " — ") {
			t.Fatalf("job row contains a bullet or em-dash separator: %q\n%s", line, out)
		}
	}
}

func noOffersJob(id int64, reason, gpuClass string, vramGB, numGPUs int, provider string) *db.Job {
	search := &blockreason.DiagnosisSearch{
		GPUClass:  gpuClass,
		VRAMGBMin: vramGB,
		NumGPUs:   numGPUs,
		Provider:  provider,
	}
	blocked := &blockreason.Structured{
		Summary:   reason,
		Launch:    reason,
		Diagnosis: &blockreason.Diagnosis{Schema: blockreason.DiagnosisSchema, Category: blockreason.CategoryNoOffers, Search: search},
	}
	return &db.Job{
		ID:                   id,
		Status:               db.StatusQueued,
		Project:              "proj",
		Description:          "needs placement",
		QueuedAt:             4_000,
		QueueBlockedReason:   reason,
		PlacementBlockedJSON: blocked.Marshal(),
	}
}

func TestFormatDiagnosisSearchAsk(t *testing.T) {
	if got := formatDiagnosisSearchAsk(nil); got != "" {
		t.Fatalf("nil search = %q, want empty", got)
	}
	tests := []struct {
		name string
		in   *blockreason.DiagnosisSearch
		want string
	}{
		{"full", &blockreason.DiagnosisSearch{GPUClass: "a100-pcie", VRAMGBMin: 80, NumGPUs: 2, Provider: "vastai"}, "a100-pcie ≥80GB ×2 vastai"},
		{"single gpu omits count", &blockreason.DiagnosisSearch{GPUClass: "rtx-2080-ti", VRAMGBMin: 11, NumGPUs: 1}, "rtx-2080-ti ≥11GB"},
		{"class only", &blockreason.DiagnosisSearch{GPUClass: "a100"}, "a100"},
		{"empty", &blockreason.DiagnosisSearch{}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatDiagnosisSearchAsk(tt.in); got != tt.want {
				t.Fatalf("formatDiagnosisSearchAsk() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRenderJobListGroupedStatusPlain_NoOffersAskUniformGoesToHeader(t *testing.T) {
	now := time.Unix(5_000, 0)
	reason := "planner: no offers from providers"
	jobs := []*db.Job{
		noOffersJob(9753, reason, "a100-pcie", 80, 2, ""),
		noOffersJob(9754, reason, "a100-pcie", 80, 2, ""),
	}
	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if !strings.Contains(out, "blocked: planner: no offers from providers — 2 jobs · wants a100-pcie ≥80GB ×2") {
		t.Fatalf("missing hoisted ask in bucket header:\n%s", out)
	}
	if strings.Contains(out, "wants a100-pcie ≥80GB ×2  wants") || strings.Contains(out, "  wants a100-pcie ≥80GB ×2\n") {
		t.Fatalf("uniform ask must not duplicate per-row:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlain_NoOffersAskMixedGoesPerRow(t *testing.T) {
	now := time.Unix(5_000, 0)
	reason := "planner: no offers from providers"
	jobs := []*db.Job{
		noOffersJob(9753, reason, "a100-pcie", 80, 2, ""),
		noOffersJob(9754, reason, "rtx-2080-ti", 11, 1, ""),
	}
	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if strings.Contains(out, "· wants ") {
		t.Fatalf("mixed asks must not hoist to the header:\n%s", out)
	}
	for _, want := range []string{"wants a100-pcie ≥80GB ×2", "wants rtx-2080-ti ≥11GB"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing per-row ask %q:\n%s", want, out)
		}
	}
}

func TestRenderJobListGroupedStatusPlain_NoOffersAskAbsentWithoutDiagnosis(t *testing.T) {
	now := time.Unix(5_000, 0)
	reason := "planner: no offers from providers"
	jobs := []*db.Job{
		{ID: 9753, Status: db.StatusQueued, Project: "proj", Description: "a", QueuedAt: 4_000, QueueBlockedReason: reason},
		{ID: 9754, Status: db.StatusQueued, Project: "proj", Description: "b", QueuedAt: 4_000, QueueBlockedReason: reason},
	}
	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if strings.Contains(out, "wants ") {
		t.Fatalf("jobs without a diagnosis search must show no ask:\n%s", out)
	}
}

func TestRenderJobListGroupedStatusPlain_NoOffersAskPartialCoverageGoesPerRow(t *testing.T) {
	now := time.Unix(5_000, 0)
	reason := "planner: no offers from providers"
	withSearch := noOffersJob(9753, reason, "a100-pcie", 80, 2, "")
	withoutSearch := noOffersJob(9754, reason, "", 0, 0, "")
	withoutSearch.PlacementBlockedJSON = (&blockreason.Structured{
		Summary:   reason,
		Launch:    reason,
		Diagnosis: &blockreason.Diagnosis{Schema: blockreason.DiagnosisSchema, Category: blockreason.CategoryNoOffers},
	}).Marshal()
	jobs := []*db.Job{withSearch, withoutSearch}
	out := renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, now)
	if strings.Contains(out, "· wants ") {
		t.Fatalf("partial coverage must not hoist to the header:\n%s", out)
	}
	if !strings.Contains(out, "wants a100-pcie ≥80GB ×2") {
		t.Fatalf("missing per-row ask for the job that has a search:\n%s", out)
	}
}

// A row with no description shows its command; the runner prefix every job
// shares is dropped so truncation keeps the part that tells jobs apart.
func TestGroupedStatusJobPartsElidesRunnerPrefixFromCommand(t *testing.T) {
	for _, tc := range []struct{ command, want string }{
		{"uv run python3 scripts/train.py --seed 7", "scripts/train.py --seed 7"},
		{"uv run scripts/eval.py", "scripts/eval.py"},
		{"python -m pkg.main", "-m pkg.main"},
		{"bash run.sh", "bash run.sh"},
	} {
		_, desc := groupedStatusJobParts(&db.Job{ID: 1, Project: "proj", Command: tc.command})
		if desc != tc.want {
			t.Fatalf("command %q shows %q, want %q", tc.command, desc, tc.want)
		}
	}
	// A real description is shown as written, even when it starts like one.
	if _, desc := groupedStatusJobParts(&db.Job{ID: 2, Project: "proj", Command: "x", Description: "python 3 upgrade"}); desc != "python 3 upgrade" {
		t.Fatalf("description rewritten to %q", desc)
	}
}

// A bucket header that wraps puts its job count on a continuation line. A
// click on any line of the header copies the whole reason and the job IDs,
// never just the fragment printed on that line.
func TestBlockedBucketCopyPayloadSurvivesWrap(t *testing.T) {
	jobs := []*db.Job{{
		ID:                 2030,
		Status:             db.StatusQueued,
		Host:               "cool30",
		Project:            "proj",
		Description:        "waiting on source sync",
		CreatedAt:          4_400,
		QueueBlockedReason: "source sync already in flight",
	}}
	// Wide enough for the reason, too narrow for the reason plus its count.
	rows := buildGroupedStatusRowsAt(jobs, 45, nil, nil, nil, nil, nil, time.Unix(5_000, 0))
	want := "waiting: source sync already in flight\nwj2030"
	lines := 0
	for _, row := range rows {
		if !row.isBlocked || len(row.jobIDs) == 0 {
			continue
		}
		lines++
		if got := blockedBucketCopyPayload(row); got != want {
			t.Fatalf("payload for line %q = %q, want %q", row.text, got, want)
		}
	}
	if lines < 2 {
		t.Fatalf("header did not wrap at width 45 (%d lines); the test needs a continuation", lines)
	}
}
