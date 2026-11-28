package campaign

import (
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func stagingPrewarmParams(priorJobStarted bool) CheckInstanceParams {
	p := preCommandParams(2*time.Hour, 30*time.Second, "staging:9624")
	phaseStart := p.Now.Add(-2 * time.Hour)
	p.InstancePhase = "staging:9624"
	p.RawInstancePhase = "staging:9624"
	p.PhaseChangedAt = &phaseStart
	p.PreCommandSince = nil
	jobs := []*db.Job{{ID: 9624, Status: db.StatusQueued}}
	if priorJobStarted {
		jobs = append(jobs, &db.Job{ID: 9623, Status: db.StatusCompleted, StartTime: p.Now.Add(-4 * time.Hour).Unix()})
	}
	p.JobState = ComputeJobState(jobs, nil)
	p.Heartbeat.ProgressAt = nil
	return p
}

func TestCheckInstance_StagingPrewarmProgressControlsStallAction(t *testing.T) {
	for _, history := range []struct {
		name    string
		started bool
	}{{"first job", false}, {"after completed predecessor", true}} {
		t.Run(history.name, func(t *testing.T) {
			t.Run("stale measured bytes terminate current prewarm", func(t *testing.T) {
				p := stagingPrewarmParams(history.started)
				last := p.Now.Add(-50 * time.Minute).Unix()
				p.Heartbeat.ProgressAt = &last
				action := newPreCommandReconciler().CheckInstance(p)
				if action.Kind != ActionSetupStalled || action.TerminalStatus != db.LaunchStatusFailed ||
					action.TerminationReason != db.TerminationReasonPhaseStall || !action.DestroyProvider ||
					!action.ResetJobs || action.AttemptOutcome != db.AttemptOutcomeOrphaned ||
					!strings.Contains(action.StallMessage, "staging:9624") {
					t.Fatalf("staging stall action = %+v; want current-job phase-stall termination", action)
				}
			})
			t.Run("advancing bytes keep long prewarm live", func(t *testing.T) {
				p := stagingPrewarmParams(history.started)
				last := p.Now.Add(-5 * time.Minute).Unix()
				p.Heartbeat.ProgressAt = &last
				action := newPreCommandReconciler().CheckInstance(p)
				if action.Kind != ActionNone || action.DestroyProvider || action.ResetJobs {
					t.Fatalf("advancing prewarm action = %+v; want live", action)
				}
			})
		})
	}
}

func TestCheckInstance_StagingRequiresCurrentProgressAndIdentity(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*CheckInstanceParams)
	}{
		{"zero progress", func(p *CheckInstanceParams) { zero := int64(0); p.Heartbeat.ProgressAt = &zero }},
		{"absent progress", func(p *CheckInstanceParams) { p.Heartbeat.ProgressAt = nil }},
		{"progress from an earlier phase", func(p *CheckInstanceParams) { old := p.Now.Add(-3 * time.Hour).Unix(); p.Heartbeat.ProgressAt = &old }},
		{"unknown raw phase", func(p *CheckInstanceParams) { p.InstancePhaseUnknown = true }},
		{"missing phase timing", func(p *CheckInstanceParams) { p.PhaseChangedAt = nil }},
		{"zero phase timing", func(p *CheckInstanceParams) { zero := time.Time{}; p.PhaseChangedAt = &zero }},
		{"heartbeat names another job", func(p *CheckInstanceParams) { p.Heartbeat.Phase = "staging:777" }},
		{"raw phase names another job", func(p *CheckInstanceParams) { p.RawInstancePhase = "staging:777" }},
		{"reconciled phase names another job", func(p *CheckInstanceParams) { p.InstancePhase = "staging:777" }},
		{"heartbeat reports command execution", func(p *CheckInstanceParams) { p.Heartbeat.Phase = "running:9624" }},
		{"heartbeat reports finalization", func(p *CheckInstanceParams) { p.Heartbeat.Phase = "finalizing:9624" }},
		{"raw phase reports command execution", func(p *CheckInstanceParams) { p.RawInstancePhase = "running:9624" }},
		{"reconciled phase reports command execution", func(p *CheckInstanceParams) { p.InstancePhase = "running:9624" }},
		{"zero job identity", func(p *CheckInstanceParams) {
			p.Heartbeat.Phase, p.RawInstancePhase, p.InstancePhase = "staging:0", "staging:0", "staging:0"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := stagingPrewarmParams(true)
			oldStarted := p.Now.Add(-3 * time.Hour)
			p.PreCommandSince = &oldStarted
			last := p.Now.Add(-50 * time.Minute).Unix()
			p.Heartbeat.ProgressAt = &last
			tc.set(&p)
			action := newPreCommandReconciler().CheckInstance(p)
			if action.Kind == ActionSetupStalled || action.DestroyProvider || action.ResetJobs || action.TerminalStatus != "" {
				t.Fatalf("unqualified current prewarm evidence authorized destruction: %+v", action)
			}
		})
	}

	for _, tc := range []struct {
		name string
		set  func(*CheckInstanceParams)
	}{
		{"unknown heartbeat", func(p *CheckInstanceParams) { p.HeartbeatUnknown = true }},
		{"stale heartbeat", func(p *CheckInstanceParams) { p.HeartbeatAge = 2 * time.Hour }},
	} {
		t.Run(tc.name+" cannot authorize precommand stall", func(t *testing.T) {
			p := stagingPrewarmParams(true)
			last := p.Now.Add(-50 * time.Minute).Unix()
			p.Heartbeat.ProgressAt = &last
			tc.set(&p)
			action := newPreCommandReconciler().CheckInstance(p)
			// Independent provider/agent-death rules keep their own authority;
			// missing fresh heartbeat evidence cannot license this stall rule.
			if action.Kind == ActionSetupStalled || action.TerminationReason == db.TerminationReasonPhaseStall {
				t.Fatalf("missing fresh heartbeat authorized precommand stall: %+v", action)
			}
		})
	}
}

func TestCheckInstance_StagingTimingDoesNotBorrowStartedJob(t *testing.T) {
	p := stagingPrewarmParams(true)
	oldStarted := p.Now.Add(-3 * time.Hour)
	phaseStart := p.Now.Add(-time.Minute)
	oldProgress := p.Now.Add(-50 * time.Minute).Unix()
	p.PreCommandSince = &oldStarted
	p.PhaseChangedAt = &phaseStart
	p.Heartbeat.ProgressAt = &oldProgress
	action := newPreCommandReconciler().CheckInstance(p)
	if action.Kind == ActionSetupStalled || action.DestroyProvider || action.ResetJobs {
		t.Fatalf("new prewarm borrowed an earlier job/phase clock: %+v", action)
	}
}
