package cmd

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/orchestration"
)

// The host list publishes why a host is cordoned, since when, by what, and
// until when, and its blackout schedule as rules with whether one is active
// now. Each cordon kind is created the way production creates it, and the
// schedule host is cordoned by the real schedule evaluator, so the test sees
// the assembly path rather than hand-built rows.
func TestHostListJSONPublishesCordonDetailAndBlackoutRules(t *testing.T) {
	database := db.SetupTestDB(t)
	ctx := context.Background()
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Skipf("timezone data unavailable: %v", err)
	}
	// A Wednesday inside Marg's window: wed 09:00-16:00 Asia/Shanghai.
	inside := time.Date(2026, 12, 2, 10, 0, 0, 0, shanghai)
	schedule := &inventory.CordonSchedule{
		Timezone: "Asia/Shanghai",
		Windows:  []inventory.CordonWindow{{Days: []string{"wed"}, Start: "09:00", End: "16:00"}},
	}
	specs := []inventory.HostSpec{
		{Name: "cd-manual"}, {Name: "cd-connectivity"}, {Name: "cd-wedge"}, {Name: "cd-open"},
		{Name: "cd-blackout", CordonSchedule: schedule},
	}
	setTestHostInventory(t, specs)
	t.Cleanup(config.SetConfigPathsForTesting(filepath.Join(t.TempDir(), "config.toml"), ""))

	for host, reason := range map[string]string{
		"cd-manual":       "maintenance",
		"cd-connectivity": "host unreachable (auto): runner state unobserved for 30m0s; re-placing queued jobs",
		"cd-wedge":        "source sync wedged (auto): 3 source-sync timeouts; re-placing queued jobs",
	} {
		if err := db.SetInventoryExecutionTargetCordoned(database, host, true, reason); err != nil {
			t.Fatal(err)
		}
	}
	if err := orchestration.EvaluateInventoryCordonSchedules(ctx, database, specs, inside); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertInventoryExecutionTarget(database, "cd-open"); err != nil {
		t.Fatal(err)
	}

	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	load := func(now time.Time) map[string]map[string]any {
		t.Helper()
		rows, err := loadHostListRows(now, database, cfg)
		if err != nil {
			t.Fatal(err)
		}
		doc, raw := decodeHostListJSON(t, rows)
		byName := map[string]map[string]any{}
		for _, entry := range doc["hosts"].([]any) {
			row := entry.(map[string]any)
			byName[row["name"].(string)] = row
		}
		for _, name := range []string{"cd-manual", "cd-connectivity", "cd-wedge", "cd-open", "cd-blackout"} {
			if byName[name] == nil {
				t.Fatalf("host %s missing: %s", name, raw)
			}
		}
		return byName
	}
	hosts := load(inside)

	// Cordons set by hand and by the two automatic detectors.
	for host, want := range map[string]struct{ reason, source string }{
		"cd-manual":       {"maintenance", "manual"},
		"cd-connectivity": {"host unreachable (auto): runner state unobserved for 30m0s; re-placing queued jobs", "connectivity"},
		"cd-wedge":        {"source sync wedged (auto): 3 source-sync timeouts; re-placing queued jobs", "source_sync_wedge"},
	} {
		row := hosts[host]
		if row["cordon_reason"] != want.reason || row["cordon_source"] != want.source {
			t.Errorf("%s: reason %v source %v, want %q %q", host, row["cordon_reason"], row["cordon_source"], want.reason, want.source)
		}
		at, _ := row["cordoned_at"].(string)
		if _, err := time.Parse(time.RFC3339, at); err != nil {
			t.Errorf("%s: cordoned_at %v is not RFC 3339: %v", host, row["cordoned_at"], err)
		}
		if until, present := row["cordon_until"]; !present || until != nil {
			t.Errorf("%s: cordon_until = %v (present %t), want an explicit null for an open-ended cordon", host, until, present)
		}
	}

	// A host that was never cordoned reports every cordon field as an explicit
	// null and no blackout.
	open := hosts["cd-open"]
	for _, key := range []string{"cordon_reason", "cordoned_at", "cordon_source", "cordon_until"} {
		if value, present := open[key]; !present || value != nil {
			t.Errorf("cd-open: %s = %v (present %t), want an explicit null", key, value, present)
		}
	}
	if windows, ok := open["blackout_windows"].([]any); !ok || len(windows) != 0 || open["blackout_active"] != false {
		t.Errorf("cd-open: blackout_windows %v blackout_active %v, want [] and false", open["blackout_windows"], open["blackout_active"])
	}

	// A schedule-owned cordon: source schedule, until the window ends, and the
	// schedule as structured rules that are active now.
	blackout := hosts["cd-blackout"]
	if blackout["cordon_source"] != "schedule" || blackout["cordon_schedule_owned"] != true {
		t.Errorf("cd-blackout: source %v owned %v, want schedule/true", blackout["cordon_source"], blackout["cordon_schedule_owned"])
	}
	if want := "2026-12-02T08:00:00Z"; blackout["cordon_until"] != want {
		t.Errorf("cd-blackout: cordon_until = %v, want %s (16:00 Shanghai)", blackout["cordon_until"], want)
	}
	if blackout["blackout_active"] != true {
		t.Errorf("cd-blackout: blackout_active = %v inside the window", blackout["blackout_active"])
	}
	wantWindows := []any{map[string]any{"days": []any{"wed"}, "start": "09:00", "end": "16:00", "timezone": "Asia/Shanghai"}}
	if !reflect.DeepEqual(blackout["blackout_windows"], wantWindows) {
		t.Errorf("cd-blackout: blackout_windows = %v, want %v", blackout["blackout_windows"], wantWindows)
	}

	// Whether a window is active comes from the rule and the clock, not from
	// the stored cordon: two days earlier the same stored cordon is still
	// there, but now is outside every window.
	monday := load(inside.AddDate(0, 0, -2))["cd-blackout"]
	if monday["blackout_active"] != false {
		t.Errorf("cd-blackout: blackout_active = %v on Monday", monday["blackout_active"])
	}
	if monday["cordon_source"] != "schedule" {
		t.Errorf("cd-blackout: stored schedule cordon lost on Monday: %v", monday["cordon_source"])
	}
}
