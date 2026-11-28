package campaign

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// reaperTestNow is the fixed evaluation clock for the table tests.
var reaperTestNow = time.Date(2026, 10, 2, 12, 0, 0, 0, time.UTC)

// baseReaperObs returns a fully-known observation set for a launch that
// booted normally: manifest dated one hour ago with a two-hour lifetime
// bound, all markers absent except a fresh heartbeat.
func baseReaperObs() ReaperObservations {
	return ReaperObservations{
		LaunchTime:       reaperTestNow.Add(-time.Hour),
		LaunchTimeKnown:  true,
		MaxLifetime:      2 * time.Hour,
		MaxLifetimeKnown: true,
		OnStartStage:     ReaperMarker{Presence: MarkerAbsent},
		BootstrapStage:   ReaperMarker{Presence: MarkerAbsent},
		Heartbeat:        ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-time.Minute)},
		GraceActivity:    ReaperMarker{Presence: MarkerAbsent},
		Complete:         ReaperMarker{Presence: MarkerAbsent},
		AgentStartup:     ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-time.Hour)},
	}
}

func TestEvaluateReaper_RulesFireExactlyAtThreshold(t *testing.T) {
	th := DefaultReaperThresholds()

	cases := []struct {
		name string
		mut  func(obs *ReaperObservations)
		rule string
	}{
		{
			name: "NeverBooted at 45m",
			mut: func(obs *ReaperObservations) {
				obs.LaunchTime = reaperTestNow.Add(-th.NeverBooted)
				obs.Heartbeat = ReaperMarker{Presence: MarkerAbsent}
			},
			rule: ReaperRuleNeverBooted,
		},
		{
			name: "BootstrapStuck at 90m",
			mut: func(obs *ReaperObservations) {
				obs.Heartbeat = ReaperMarker{Presence: MarkerAbsent}
				obs.BootstrapStage = ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-th.BootstrapStuck)}
			},
			rule: ReaperRuleBootstrapStuck,
		},
		{
			name: "AgentGone at 60m",
			mut: func(obs *ReaperObservations) {
				obs.Heartbeat = ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-th.AgentGone)}
			},
			rule: ReaperRuleAgentGone,
		},
		{
			name: "LifetimeExceeded at max lifetime plus 30m",
			mut: func(obs *ReaperObservations) {
				obs.AgentStartup.ModTime = reaperTestNow.Add(-(obs.MaxLifetime + th.LifetimeMargin))
			},
			rule: ReaperRuleLifetimeExceeded,
		},
		{
			name: "SelfDestructFailed at 30m",
			mut: func(obs *ReaperObservations) {
				obs.Complete = ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-th.CompleteMargin)}
			},
			rule: ReaperRuleSelfDestructFailed,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name+"/at", func(t *testing.T) {
			obs := baseReaperObs()
			tc.mut(&obs)
			dec := EvaluateReaper(obs, reaperTestNow, th)
			if dec.Rule != tc.rule {
				t.Fatalf("Rule = %q (skipped %v), want %q at exactly the threshold", dec.Rule, dec.Skipped, tc.rule)
			}
			if dec.Evidence == "" {
				t.Fatalf("Evidence empty for firing rule %q", dec.Rule)
			}
		})
		t.Run(tc.name+"/before", func(t *testing.T) {
			obs := baseReaperObs()
			tc.mut(&obs)
			// Subtract one second from whichever anchor the mutation set.
			shiftLater := func(m *ReaperMarker) {
				if m.Presence == MarkerPresent {
					m.ModTime = m.ModTime.Add(time.Second)
				}
			}
			shiftLater(&obs.OnStartStage)
			shiftLater(&obs.BootstrapStage)
			shiftLater(&obs.Heartbeat)
			shiftLater(&obs.Complete)
			shiftLater(&obs.AgentStartup)
			if !obs.LaunchTime.IsZero() && obs.LaunchTimeKnown {
				obs.LaunchTime = obs.LaunchTime.Add(time.Second)
			}
			dec := EvaluateReaper(obs, reaperTestNow, th)
			if dec.Rule == tc.rule {
				t.Fatalf("Rule %q fired one second before its threshold (evidence %q)", tc.rule, dec.Evidence)
			}
		})
	}
}

// TestEvaluateReaper_UnknownMarkerBlocksEachRule: when any marker a rule
// consults is unknown, the rule must not fire and must be reported skipped.
func TestEvaluateReaper_UnknownMarkerBlocksEachRule(t *testing.T) {
	th := DefaultReaperThresholds()

	cases := []struct {
		name    string
		mut     func(obs *ReaperObservations)
		skipped string // substring of the skip entry for the rule
	}{
		{
			name: "NeverBooted unknown launch time",
			mut: func(obs *ReaperObservations) {
				obs.LaunchTimeKnown = false
				obs.Heartbeat = ReaperMarker{Presence: MarkerAbsent}
			},
			skipped: ReaperRuleNeverBooted + ": launch time unknown",
		},
		{
			name: "NeverBooted unknown onstart stage",
			mut: func(obs *ReaperObservations) {
				obs.LaunchTime = reaperTestNow.Add(-2 * time.Hour)
				obs.OnStartStage = ReaperMarker{Presence: MarkerUnknown}
				obs.Heartbeat = ReaperMarker{Presence: MarkerAbsent}
			},
			skipped: ReaperRuleNeverBooted + ": onstart stage marker unknown",
		},
		{
			name: "BootstrapStuck unknown heartbeat",
			mut: func(obs *ReaperObservations) {
				obs.Heartbeat = ReaperMarker{Presence: MarkerUnknown}
				obs.BootstrapStage = ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-2 * time.Hour)}
			},
			skipped: ReaperRuleBootstrapStuck + ": heartbeat marker unknown",
		},
		{
			name: "BootstrapStuck unknown bootstrap stage",
			mut: func(obs *ReaperObservations) {
				obs.Heartbeat = ReaperMarker{Presence: MarkerAbsent}
				obs.BootstrapStage = ReaperMarker{Presence: MarkerUnknown}
			},
			skipped: ReaperRuleBootstrapStuck + ": bootstrap stage marker unknown",
		},
		{
			name: "AgentGone unknown heartbeat",
			mut: func(obs *ReaperObservations) {
				obs.Heartbeat = ReaperMarker{Presence: MarkerUnknown}
			},
			skipped: ReaperRuleAgentGone + ": heartbeat marker unknown",
		},
		{
			name: "LifetimeExceeded unknown manifest",
			mut: func(obs *ReaperObservations) {
				obs.MaxLifetimeKnown = false
				obs.LaunchTime = reaperTestNow.Add(-4 * time.Hour)
			},
			skipped: ReaperRuleLifetimeExceeded + ": manifest supervisor settings unknown",
		},
		{
			name: "LifetimeExceeded unknown grace extend",
			mut: func(obs *ReaperObservations) {
				obs.LaunchTime = reaperTestNow.Add(-(obs.MaxLifetime + th.LifetimeMargin))
				obs.GraceActivity = ReaperMarker{Presence: MarkerUnknown}
			},
			skipped: ReaperRuleLifetimeExceeded + ": grace activity unknown",
		},
		{
			name: "SelfDestructFailed unknown complete",
			mut: func(obs *ReaperObservations) {
				obs.Complete = ReaperMarker{Presence: MarkerUnknown}
			},
			skipped: ReaperRuleSelfDestructFailed + ": campaign-complete marker unknown",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obs := baseReaperObs()
			tc.mut(&obs)
			dec := EvaluateReaper(obs, reaperTestNow, th)
			if dec.Rule != "" {
				t.Fatalf("Rule = %q fired with an unknown marker in evidence (skipped %v)", dec.Rule, dec.Skipped)
			}
			found := false
			for _, s := range dec.Skipped {
				if strings.HasPrefix(s, tc.skipped) {
					found = true
				}
			}
			if !found {
				t.Fatalf("Skipped = %v, want entry %q", dec.Skipped, tc.skipped)
			}
		})
	}
}

func TestEvaluateReaper_NeverBooted_NotWithAnyMarkerPresent(t *testing.T) {
	th := DefaultReaperThresholds()
	present := ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-2 * time.Hour)}

	for _, marker := range []struct {
		name string
		mut  func(obs *ReaperObservations)
	}{
		{"onstart stage", func(obs *ReaperObservations) { obs.OnStartStage = present }},
		{"bootstrap stage", func(obs *ReaperObservations) { obs.BootstrapStage = present }},
		{"heartbeat", func(obs *ReaperObservations) { obs.Heartbeat = present }},
	} {
		t.Run(marker.name, func(t *testing.T) {
			obs := baseReaperObs()
			obs.LaunchTime = reaperTestNow.Add(-th.NeverBooted)
			marker.mut(&obs)
			dec := EvaluateReaper(obs, reaperTestNow, th)
			if dec.Rule == ReaperRuleNeverBooted {
				t.Fatalf("NeverBooted fired with %s marker present", marker.name)
			}
		})
	}
}

func TestEvaluateReaper_AgentGone_NotForFreshHeartbeat(t *testing.T) {
	obs := baseReaperObs() // heartbeat one minute old
	dec := EvaluateReaper(obs, reaperTestNow, DefaultReaperThresholds())
	if dec.Rule == ReaperRuleAgentGone {
		t.Fatalf("AgentGone fired for a one-minute-old heartbeat")
	}
}

func TestEvaluateReaper_LifetimeExceeded_GraceActivityBlocks(t *testing.T) {
	th := DefaultReaperThresholds()
	old := baseReaperObs()
	old.AgentStartup.ModTime = reaperTestNow.Add(-(old.MaxLifetime + th.LifetimeMargin))

	present := old
	present.GraceActivity = ReaperMarker{Presence: MarkerPresent}
	if dec := EvaluateReaper(present, reaperTestNow, th); dec.Rule == ReaperRuleLifetimeExceeded {
		t.Fatalf("LifetimeExceeded fired with grace activity present (extension or resubmission moved the end)")
	}

	unknown := old
	unknown.GraceActivity = ReaperMarker{Presence: MarkerUnknown}
	if dec := EvaluateReaper(unknown, reaperTestNow, th); dec.Rule == ReaperRuleLifetimeExceeded {
		t.Fatalf("LifetimeExceeded fired with grace activity unknown")
	}
}

func TestEvaluateReaper_LifetimeExceeded_ZeroMaxLifetime(t *testing.T) {
	obs := baseReaperObs()
	obs.MaxLifetime = 0
	obs.LaunchTime = reaperTestNow.Add(-72 * time.Hour) // far past any margin
	dec := EvaluateReaper(obs, reaperTestNow, DefaultReaperThresholds())
	if dec.Rule == ReaperRuleLifetimeExceeded {
		t.Fatalf("LifetimeExceeded fired with max lifetime zero (no bound set)")
	}
	for _, s := range dec.Skipped {
		if strings.HasPrefix(s, ReaperRuleLifetimeExceeded) {
			t.Fatalf("LifetimeExceeded reported skipped with manifest positively read: %v", dec.Skipped)
		}
	}
}

func TestEvaluateReaper_SelfDestructFailed_At30m(t *testing.T) {
	th := DefaultReaperThresholds()
	obs := baseReaperObs()
	obs.Complete = ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-th.CompleteMargin)}
	dec := EvaluateReaper(obs, reaperTestNow, th)
	if dec.Rule != ReaperRuleSelfDestructFailed {
		t.Fatalf("Rule = %q, want %q", dec.Rule, ReaperRuleSelfDestructFailed)
	}
}

// TestEvaluateReaper_MissingManifestBlocksAgeRules: a launch whose manifest
// is not confirmed present cannot be dated; the age-based rules must skip,
// not fire, and must not treat the missing manifest as evidence either way.
func TestEvaluateReaper_MissingManifestBlocksAgeRules(t *testing.T) {
	th := DefaultReaperThresholds()
	obs := baseReaperObs()
	obs.LaunchTimeKnown = false
	obs.Heartbeat = ReaperMarker{Presence: MarkerAbsent}
	dec := EvaluateReaper(obs, reaperTestNow, th)
	if dec.Rule != "" {
		t.Fatalf("Rule = %q fired with launch time unknown", dec.Rule)
	}
	// LifetimeExceeded is anchored on the agent's start, not the launch time.
	want := map[string]bool{ReaperRuleNeverBooted: false}
	for _, s := range dec.Skipped {
		for rule := range want {
			if strings.HasPrefix(s, rule+":") {
				want[rule] = true
			}
		}
	}
	for rule, found := range want {
		if !found {
			t.Errorf("Skipped = %v, want %q entry (missing manifest must block the age-based rule)", dec.Skipped, rule)
		}
	}
}

// TestEvaluateReaper_Incident20261002 covers the two rental shapes from the
// 2026-10-02 incident (spec § ExternalReaper).
func TestEvaluateReaper_Incident20261002(t *testing.T) {
	th := DefaultReaperThresholds()

	// wi8144: no bootstrap activity of any kind, 2.5h old → NeverBooted.
	wi8144 := baseReaperObs()
	wi8144.LaunchTime = reaperTestNow.Add(-150 * time.Minute)
	wi8144.Heartbeat = ReaperMarker{Presence: MarkerAbsent}
	if dec := EvaluateReaper(wi8144, reaperTestNow, th); dec.Rule != ReaperRuleNeverBooted {
		t.Fatalf("wi8144 shape: Rule = %q (skipped %v), want %q", dec.Rule, dec.Skipped, ReaperRuleNeverBooted)
	}

	// wi8145: onstart/bootstrap stage stuck at "extracting sources" written
	// 2.5h ago, no heartbeat → BootstrapStuck.
	wi8145 := baseReaperObs()
	wi8145.LaunchTime = reaperTestNow.Add(-150 * time.Minute)
	wi8145.Heartbeat = ReaperMarker{Presence: MarkerAbsent}
	wi8145.BootstrapStage = ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-150 * time.Minute)}
	if dec := EvaluateReaper(wi8145, reaperTestNow, th); dec.Rule != ReaperRuleBootstrapStuck {
		t.Fatalf("wi8145 shape: Rule = %q (skipped %v), want %q", dec.Rule, dec.Skipped, ReaperRuleBootstrapStuck)
	}
}

// TestEvaluateReaper_HealthyInstanceNoFire: an instance inside every
// threshold with all reads known produces no rule and no skip.
func TestEvaluateReaper_HealthyInstanceNoFire(t *testing.T) {
	dec := EvaluateReaper(baseReaperObs(), reaperTestNow, DefaultReaperThresholds())
	if dec.Rule != "" || len(dec.Skipped) != 0 {
		t.Fatalf("decision = %+v, want no rule and no skips", dec)
	}
}

// TestEvaluateReaper_BootstrapStuck_LatestOfTwoStages: the rule measures the
// later of the two stage-marker writes; a recent onstart write keeps a stale
// bootstrap write from firing the rule.
func TestEvaluateReaper_BootstrapStuck_LatestOfTwoStages(t *testing.T) {
	th := DefaultReaperThresholds()
	obs := baseReaperObs()
	obs.Heartbeat = ReaperMarker{Presence: MarkerAbsent}
	obs.BootstrapStage = ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-2 * time.Hour)}
	obs.OnStartStage = ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-5 * time.Minute)}
	if dec := EvaluateReaper(obs, reaperTestNow, th); dec.Rule == ReaperRuleBootstrapStuck {
		t.Fatalf("BootstrapStuck fired although the onstart stage marker was written 5m ago")
	}
}

// TestReaperRuleTermination pins the intent status/reason mapping so the
// laptop records reaper kills the way its own rules would.
func TestReaperRuleTermination(t *testing.T) {
	cases := map[string][2]string{
		ReaperRuleNeverBooted:        {"failed", "bootstrap_timeout"},
		ReaperRuleBootstrapStuck:     {"failed", "bootstrap_timeout"},
		ReaperRuleAgentGone:          {"failed", "infra_failure"},
		ReaperRuleLifetimeExceeded:   {"failed", "infra_failure"},
		ReaperRuleSelfDestructFailed: {"completed", "completed"},
	}
	for rule, want := range cases {
		status, reason := ReaperRuleTermination(rule)
		if status != want[0] || reason != want[1] {
			t.Errorf("ReaperRuleTermination(%q) = (%q, %q), want (%q, %q)", rule, status, reason, want[0], want[1])
		}
	}
}

// An outbid interruptible pauses: the provider lists it stopped and the
// container writes nothing. The reconciler waits stalePauseTimeout for a
// resume, so the reaper's age and heartbeat rules must wait longer.
func TestEvaluateReaper_PausedInstanceWaitsPastStalePauseTimeout(t *testing.T) {
	th := DefaultReaperThresholds()
	obs := baseReaperObs()
	obs.MaxLifetime = 0
	obs.ProviderPaused = true
	obs.Heartbeat = ReaperMarker{Presence: MarkerPresent, ModTime: reaperTestNow.Add(-stalePauseTimeout)}
	if dec := EvaluateReaper(obs, reaperTestNow, th); dec.Rule != "" {
		t.Fatalf("%s fired on a paused instance at the reconciler's own pause timeout", dec.Rule)
	}
	obs.Heartbeat.ModTime = reaperTestNow.Add(-th.PausedHold)
	if dec := EvaluateReaper(obs, reaperTestNow, th); dec.Rule != ReaperRuleAgentGone {
		t.Fatalf("rule = %q past the paused hold, want AgentGone", dec.Rule)
	}
	if th.PausedHold <= stalePauseTimeout {
		t.Fatalf("paused hold %s must exceed the reconciler's %s", th.PausedHold, stalePauseTimeout)
	}
}

// The supervisor measures MaxLifetime from the agent's start. A slow start
// (launch 3h ago, agent up 1h ago, 2h bound) must not read as exceeded.
func TestEvaluateReaper_LifetimeMeasuredFromAgentStart(t *testing.T) {
	th := DefaultReaperThresholds()
	obs := baseReaperObs()
	obs.LaunchTime = reaperTestNow.Add(-3 * time.Hour)
	obs.AgentStartup.ModTime = reaperTestNow.Add(-time.Hour)
	if dec := EvaluateReaper(obs, reaperTestNow, th); dec.Rule == ReaperRuleLifetimeExceeded {
		t.Fatalf("LifetimeExceeded fired from the launch time: %s", dec.Evidence)
	}
	obs.AgentStartup = ReaperMarker{Presence: MarkerUnknown}
	dec := EvaluateReaper(obs, reaperTestNow, th)
	if dec.Rule == ReaperRuleLifetimeExceeded || !slices.Contains(dec.Skipped, ReaperRuleLifetimeExceeded+": agent-startup marker unknown") {
		t.Fatalf("decision = %+v, want LifetimeExceeded skipped on an unknown agent start", dec)
	}
}
