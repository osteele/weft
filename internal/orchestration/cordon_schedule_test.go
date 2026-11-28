package orchestration

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
)

func TestInventoryCordonScheduleEntryExitAndRestart(t *testing.T) {
	database := openMigratedTestDB(t)
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	host := inventory.HostSpec{Name: "schedule-test", CordonSchedule: &inventory.CordonSchedule{Timezone: "Asia/Shanghai", Windows: []inventory.CordonWindow{{Days: []string{"wed"}, Start: "09:00", End: "10:00"}}}}
	entry := time.Date(2026, 11, 18, 9, 30, 0, 0, loc)
	if err := evaluateInventoryCordonSchedule(context.Background(), database, host, entry); err != nil {
		t.Fatal(err)
	}
	cordoned, reason, err := db.IsInventoryExecutionTargetCordoned(context.Background(), database, host.Name)
	if err != nil || !cordoned {
		t.Fatalf("entry cordon = %v %q %v", cordoned, reason, err)
	}
	state, err := db.GetInventoryCordonScheduleState(context.Background(), database, host.Name)
	if err != nil || state == nil || !state.Restore {
		t.Fatalf("persisted state = %#v, %v", state, err)
	}
	if err := evaluateInventoryCordonSchedule(context.Background(), database, host, entry.Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	cordoned, _, _ = db.IsInventoryExecutionTargetCordoned(context.Background(), database, host.Name)
	if !cordoned {
		t.Fatal("re-evaluation duplicated or removed active cordon")
	}
	if err := evaluateInventoryCordonSchedule(context.Background(), database, host, time.Date(2026, 11, 18, 10, 1, 0, 0, loc)); err != nil {
		t.Fatal(err)
	}
	cordoned, _, _ = db.IsInventoryExecutionTargetCordoned(context.Background(), database, host.Name)
	if cordoned {
		t.Fatal("schedule-owned cordon was not restored")
	}
	state, err = db.GetInventoryCordonScheduleState(context.Background(), database, host.Name)
	if err != nil || state != nil {
		t.Fatalf("state after exit = %#v, %v", state, err)
	}
	// A later pass after the same window must not restore again or recreate
	// the occurrence after its end.
	if err := evaluateInventoryCordonSchedule(context.Background(), database, host, time.Date(2026, 11, 18, 10, 2, 0, 0, loc)); err != nil {
		t.Fatal(err)
	}
	cordoned, _, err = db.IsInventoryExecutionTargetCordoned(context.Background(), database, host.Name)
	if err != nil || cordoned {
		t.Fatalf("post-exit pass changed cordon: %v, %v", cordoned, err)
	}
}

func TestInventoryCordonSchedulePreservesManualCordon(t *testing.T) {
	database := openMigratedTestDB(t)
	loc, _ := time.LoadLocation("Asia/Shanghai")
	host := inventory.HostSpec{Name: "manual-schedule-test", CordonSchedule: &inventory.CordonSchedule{Timezone: "Asia/Shanghai", Windows: []inventory.CordonWindow{{Days: []string{"wed"}, Start: "23:00", End: "01:00"}}}}
	if err := db.SetInventoryExecutionTargetCordoned(database, host.Name, true, "operator maintenance"); err != nil {
		t.Fatal(err)
	}
	if err := evaluateInventoryCordonSchedule(context.Background(), database, host, time.Date(2026, 11, 18, 23, 30, 0, 0, loc)); err != nil {
		t.Fatal(err)
	}
	if err := db.SetInventoryExecutionTargetCordoned(database, host.Name, true, "operator maintenance during window"); err != nil {
		t.Fatal(err)
	}
	if err := evaluateInventoryCordonSchedule(context.Background(), database, host, time.Date(2026, 11, 19, 1, 1, 0, 0, loc)); err != nil {
		t.Fatal(err)
	}
	cordoned, reason, err := db.IsInventoryExecutionTargetCordoned(context.Background(), database, host.Name)
	if err != nil || !cordoned || reason != "operator maintenance during window" {
		t.Fatalf("manual cordon changed: %v %q %v", cordoned, reason, err)
	}
}

func TestInventoryCordonScheduleManualUncordonEndsOccurrence(t *testing.T) {
	database := openMigratedTestDB(t)
	loc, _ := time.LoadLocation("Asia/Shanghai")
	host := inventory.HostSpec{Name: "manual-un-cordon-test", CordonSchedule: &inventory.CordonSchedule{Timezone: "Asia/Shanghai", Windows: []inventory.CordonWindow{{Days: []string{"wed"}, Start: "09:00", End: "10:00"}}}}
	entry := time.Date(2026, 11, 18, 9, 10, 0, 0, loc)
	if err := evaluateInventoryCordonSchedule(context.Background(), database, host, entry); err != nil {
		t.Fatal(err)
	}
	if err := db.SetInventoryExecutionTargetCordonedManually(database, host.Name, false, ""); err != nil {
		t.Fatal(err)
	}
	state, err := db.GetInventoryCordonScheduleState(context.Background(), database, host.Name)
	if err != nil || state == nil || !state.Tombstone {
		t.Fatalf("explicit operator uncordon did not persist tombstone: %#v err=%v", state, err)
	}
	if err := evaluateInventoryCordonSchedule(context.Background(), database, host, entry.Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	cordoned, _, err := db.IsInventoryExecutionTargetCordoned(context.Background(), database, host.Name)
	if err != nil || cordoned {
		t.Fatalf("manual uncordon was reversed: cordoned=%v err=%v", cordoned, err)
	}
}

// Guards expired orphan occurrence cleanup when an inventory schedule is removed.
func TestInventoryCordonScheduleRestoresRemovedSchedule(t *testing.T) {
	database := openMigratedTestDB(t)
	loc, _ := time.LoadLocation("Asia/Shanghai")
	host := inventory.HostSpec{Name: "removed-schedule-test", CordonSchedule: &inventory.CordonSchedule{Timezone: "Asia/Shanghai", Windows: []inventory.CordonWindow{{Days: []string{"wed"}, Start: "09:00", End: "10:00"}}}}
	entry := time.Date(2026, 11, 18, 9, 10, 0, 0, loc)
	if err := EvaluateInventoryCordonSchedules(context.Background(), database, []inventory.HostSpec{host}, entry); err != nil {
		t.Fatal(err)
	}
	if err := EvaluateInventoryCordonSchedules(context.Background(), database, []inventory.HostSpec{{Name: host.Name}}, time.Date(2026, 11, 18, 10, 1, 0, 0, loc)); err != nil {
		t.Fatal(err)
	}
	cordoned, _, err := db.IsInventoryExecutionTargetCordoned(context.Background(), database, host.Name)
	if err != nil || cordoned {
		t.Fatalf("orphan cordon remains: cordoned=%v err=%v", cordoned, err)
	}
	state, err := db.GetInventoryCordonScheduleState(context.Background(), database, host.Name)
	if err != nil || state != nil {
		t.Fatalf("orphan state remains: %#v err=%v", state, err)
	}
}

// Guards re-application and ownership transfer after an automatic source-sync lift.
func TestInventoryCordonScheduleReappliesAfterAutomaticLift(t *testing.T) {
	database := openMigratedTestDB(t)
	loc, _ := time.LoadLocation("Asia/Shanghai")
	host := inventory.HostSpec{Name: "automatic-lift-test", CordonSchedule: &inventory.CordonSchedule{Timezone: "Asia/Shanghai", Windows: []inventory.CordonWindow{{Days: []string{"wed"}, Start: "09:00", End: "10:00"}}}}
	entry := time.Date(2026, 11, 18, 9, 10, 0, 0, loc)
	if err := db.SetInventoryExecutionTargetCordoned(database, host.Name, true, "source-sync automatic cordon"); err != nil {
		t.Fatal(err)
	}
	if err := evaluateInventoryCordonSchedule(context.Background(), database, host, entry); err != nil {
		t.Fatal(err)
	}
	if err := db.SetInventoryExecutionTargetCordoned(database, host.Name, false, ""); err != nil {
		t.Fatal(err)
	}
	if err := evaluateInventoryCordonSchedule(context.Background(), database, host, entry.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	cordoned, reason, err := db.IsInventoryExecutionTargetCordoned(context.Background(), database, host.Name)
	if err != nil || !cordoned || !strings.HasPrefix(reason, "scheduled blackout") {
		t.Fatalf("schedule did not reapply: cordoned=%v reason=%q err=%v", cordoned, reason, err)
	}
	state, err := db.GetInventoryCordonScheduleState(context.Background(), database, host.Name)
	if err != nil || state == nil || !state.Restore || state.Tombstone {
		t.Fatalf("schedule does not own re-applied cordon: %#v err=%v", state, err)
	}
}

func TestScheduleOccurrenceUsesConfiguredTimezoneAndOvernight(t *testing.T) {
	schedule := &inventory.CordonSchedule{Timezone: "Asia/Shanghai", Windows: []inventory.CordonWindow{{Days: []string{"wed"}, Start: "23:00", End: "01:00"}}}
	now := time.Date(2026, 11, 18, 15, 30, 0, 0, time.UTC) // Wednesday 23:30 in Shanghai
	start, end, _, active, err := scheduleOccurrence(schedule, now)
	if err != nil || !active || start.In(time.FixedZone("CST", 8*3600)).Weekday() != time.Wednesday || end.Sub(start) != 2*time.Hour {
		t.Fatalf("occurrence = %s..%s active=%v err=%v", start, end, active, err)
	}
}
