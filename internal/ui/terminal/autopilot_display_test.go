package terminal

import (
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func TestAutopilotStatusLineDisabledBeatsTransientStates(t *testing.T) {
	// A disabled autopilot must report "off" even when a doomed pass is
	// in flight and jobs are blocked — both of which would otherwise
	// render lines that imply the autopilot is working.
	line := autopilotStatusLine(autopilotDisplayInput{
		paused:         true,
		pausedReason:   "manual relaunch",
		inFlight:       true,
		passStartedAt:  time.Now(),
		blockedSummary: "waiting for output from wj2037",
		blockedJobs:    1,
	})
	if !strings.Contains(line, "off") {
		t.Fatalf("status line = %q, want off", line)
	}
	if !strings.Contains(line, "manual relaunch") {
		t.Fatalf("status line = %q, want pause reason", line)
	}
	for _, banned := range []string{"evaluating", "blocked"} {
		if strings.Contains(line, banned) {
			t.Fatalf("status line = %q, want off to override %q", line, banned)
		}
	}
}

func TestAutopilotStatusLineBlockedUsesBlockedWording(t *testing.T) {
	// The blocked state must say "blocked", not "paused" — the watch TUI
	// historically mislabeled it, colliding with the global enabled state.
	line := autopilotStatusLine(autopilotDisplayInput{
		blockedSummary: "no offers from providers",
		blockedJobs:    2,
		unplaced:       2,
	})
	if !strings.Contains(line, "Autopilot: blocked — no offers from providers") {
		t.Fatalf("status line = %q, want blocked wording", line)
	}
	if strings.Contains(line, "paused") {
		t.Fatalf("status line = %q, blocked state must not say paused", line)
	}
}

// The job count must appear exactly once on the blocked line. The summary
// from AutoPilotBlockSummaryWithCount already embeds it in both shapes
// ("2 jobs blocked" for many reasons, "<reason> (2 jobs)" for one shared
// reason); the formatter must not append "(%d jobs)" again.
func TestAutopilotStatusLineBlockedMultiReasonPrintsCountOnce(t *testing.T) {
	line := autopilotStatusLine(autopilotDisplayInput{
		blockedSummary: "2 jobs blocked",
		blockedJobs:    2,
		summaryCounted: true,
		unplaced:       2,
	})
	if line != "Autopilot: blocked — 2 jobs blocked" {
		t.Fatalf("status line = %q, want count exactly once", line)
	}
}

func TestAutopilotStatusLineBlockedSharedReasonPrintsCountOnce(t *testing.T) {
	line := autopilotStatusLine(autopilotDisplayInput{
		blockedSummary: "no offers from providers (2 jobs)",
		blockedJobs:    2,
		summaryCounted: true,
		unplaced:       2,
	})
	if strings.Count(line, "(2 jobs)") != 1 {
		t.Fatalf("status line = %q, want shared-reason count exactly once", line)
	}
}

// The watch TUI supplies raw reasons with no count of their own; the line
// must still say how many jobs are blocked.
func TestAutopilotStatusLineBlockedUncountedReasonGetsCount(t *testing.T) {
	line := autopilotStatusLine(autopilotDisplayInput{
		blockedSummary: "no eligible relaunch candidates",
		blockedJobs:    3,
		unplaced:       3,
	})
	if line != "Autopilot: blocked — no eligible relaunch candidates (3 jobs)" {
		t.Fatalf("status line = %q, want the count appended once", line)
	}
}

func TestAutopilotStatusLineMixedBlockedAndWaitingKeepsMonitoring(t *testing.T) {
	line := autopilotStatusLine(autopilotDisplayInput{
		blockedSummary: "2 jobs blocked",
		blockedJobs:    2,
		unplaced:       6,
		running:        2,
	})
	if strings.Contains(line, "Autopilot: blocked") {
		t.Fatalf("status line = %q, want mixed blocked/waiting jobs to keep monitoring", line)
	}
	if !strings.Contains(line, "Autopilot: monitoring") || !strings.Contains(line, "6 unplaced") {
		t.Fatalf("status line = %q, want monitoring with unplaced count", line)
	}
}

func TestAutopilotStatusLineEmptyOnlyWhileBudgetPromptOpen(t *testing.T) {
	if line := autopilotStatusLine(autopilotDisplayInput{inputActive: true}); line != "" {
		t.Fatalf("status line = %q, want empty while the budget prompt is open", line)
	}
	if line := autopilotStatusLine(autopilotDisplayInput{paused: true}); line == "" {
		t.Fatal("a disabled autopilot must still render an off line")
	}
}

func TestAutopilotStatusLineCanSuppressTarget(t *testing.T) {
	line := autopilotStatusLine(autopilotDisplayInput{
		syncing:        true,
		syncHosts:      []string{"cool30", "studio"},
		targetCents:    350,
		suppressTarget: true,
	})
	if line != "Autopilot: syncing cool30, studio..." {
		t.Fatalf("status line = %q, want target omitted", line)
	}
	if strings.Contains(line, "target") {
		t.Fatalf("status line = %q, target should be omitted", line)
	}
}

func TestAutopilotFooterState(t *testing.T) {
	if got := autopilotFooterState(false); got != "on" {
		t.Fatalf("autopilotFooterState(false) = %q, want on", got)
	}
	if got := autopilotFooterState(true); got != "off" {
		t.Fatalf("autopilotFooterState(true) = %q, want off", got)
	}
}

func TestAutopilotPauseStateReadsDB(t *testing.T) {
	database := db.SetupTestDB(t)

	if paused, reason := autopilotPauseState(database); paused || reason != "" {
		t.Fatalf("fresh DB: paused=%v reason=%q, want false/empty", paused, reason)
	}

	if _, err := db.PauseAutopilot(database, "tester", "verifying cu124 fix"); err != nil {
		t.Fatalf("PauseAutopilot: %v", err)
	}
	paused, reason := autopilotPauseState(database)
	if !paused {
		t.Fatal("after PauseAutopilot: paused = false, want true")
	}
	if reason != "verifying cu124 fix" {
		t.Fatalf("after PauseAutopilot: reason = %q, want %q", reason, "verifying cu124 fix")
	}

	if _, err := db.ResumeAutopilot(database); err != nil {
		t.Fatalf("ResumeAutopilot: %v", err)
	}
	if paused, _ := autopilotPauseState(database); paused {
		t.Fatal("after ResumeAutopilot: paused = true, want false")
	}
}
