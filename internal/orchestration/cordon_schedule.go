package orchestration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/oplog"
)

// EvaluateInventoryCordonSchedules applies and restores schedule occurrences from SQLite.
func EvaluateInventoryCordonSchedules(ctx context.Context, database *sql.DB, hosts []inventory.HostSpec, now time.Time) error {
	present := make(map[string]bool, len(hosts))
	for _, host := range hosts {
		present[host.Name] = host.CordonSchedule != nil
		if host.CordonSchedule == nil {
			continue
		}
		if err := evaluateInventoryCordonSchedule(ctx, database, host, now); err != nil {
			return fmt.Errorf("host %s cordon schedule: %w", host.Name, err)
		}
	}
	states, err := db.ListInventoryCordonScheduleStates(ctx, database)
	if err != nil {
		return err
	}
	for host, state := range states {
		if present[host] || now.Unix() < state.End {
			continue
		}
		if err := restoreAndClearInventoryCordonSchedule(ctx, database, host, state); err != nil {
			return fmt.Errorf("host %s cordon schedule cleanup: %w", host, err)
		}
	}
	return nil
}

func restoreAndClearInventoryCordonSchedule(ctx context.Context, database *sql.DB, host string, state db.InventoryCordonScheduleState) error {
	cordoned, reason, err := db.IsInventoryExecutionTargetCordoned(ctx, database, host)
	if err != nil {
		return err
	}
	if state.Restore && cordoned && reason == state.Reason {
		if err := db.SetInventoryExecutionTargetCordoned(database, host, false, ""); err != nil {
			return err
		}
		oplog.Log("host.cordon_schedule.restored", oplog.WithHost(host), oplog.WithDetail(state.Reason))
	}
	return db.ClearInventoryCordonScheduleState(ctx, database, host)
}

func scheduleOccurrence(schedule *inventory.CordonSchedule, now time.Time) (start, end time.Time, reason string, active bool, err error) {
	loc := time.Local
	if schedule.Timezone != "" {
		loc, err = time.LoadLocation(schedule.Timezone)
		if err != nil {
			return
		}
	}
	localNow := now.In(loc)
	for _, w := range schedule.Windows {
		begin, e1 := time.Parse("15:04", w.Start)
		finish, e2 := time.Parse("15:04", w.End)
		if e1 != nil || e2 != nil {
			err = fmt.Errorf("invalid schedule time")
			return
		}
		mins := finish.Hour()*60 + finish.Minute() - begin.Hour()*60 - begin.Minute()
		if mins <= 0 {
			mins += 24 * 60
		}
		for delta := -1; delta <= 0; delta++ {
			day := localNow.AddDate(0, 0, delta)
			if !hasWeekday(w.Days, day.Weekday()) {
				continue
			}
			s := time.Date(day.Year(), day.Month(), day.Day(), begin.Hour(), begin.Minute(), 0, 0, loc)
			e := s.Add(time.Duration(mins) * time.Minute)
			if !localNow.Before(s) && localNow.Before(e) {
				start, end, active = s, e, true
				reason = fmt.Sprintf("scheduled blackout (%s %s-%s %s)", day.Weekday(), w.Start, w.End, loc.String())
				return
			}
		}
	}
	return
}

// NextCordonTransition returns the next schedule window start or end after
// now, in the schedule's timezone. ok is false when the schedule is nil, has
// no parseable windows, or names an unknown timezone.
func NextCordonTransition(schedule *inventory.CordonSchedule, now time.Time) (next time.Time, ok bool) {
	if schedule == nil {
		return time.Time{}, false
	}
	loc := time.Local
	if schedule.Timezone != "" {
		loaded, err := time.LoadLocation(schedule.Timezone)
		if err != nil {
			return time.Time{}, false
		}
		loc = loaded
	}
	localNow := now.In(loc)
	for _, w := range schedule.Windows {
		begin, e1 := time.Parse("15:04", w.Start)
		finish, e2 := time.Parse("15:04", w.End)
		if e1 != nil || e2 != nil {
			continue
		}
		mins := finish.Hour()*60 + finish.Minute() - begin.Hour()*60 - begin.Minute()
		if mins <= 0 {
			mins += 24 * 60
		}
		for delta := -1; delta <= 8; delta++ {
			day := localNow.AddDate(0, 0, delta)
			if !hasWeekday(w.Days, day.Weekday()) {
				continue
			}
			s := time.Date(day.Year(), day.Month(), day.Day(), begin.Hour(), begin.Minute(), 0, 0, loc)
			e := s.Add(time.Duration(mins) * time.Minute)
			for _, transition := range []time.Time{s, e} {
				if transition.After(now) && (next.IsZero() || transition.Before(next)) {
					next = transition
				}
			}
		}
	}
	return next, !next.IsZero()
}

// ActiveCordonWindow reports the schedule window that contains now, with its
// start and end in the schedule's timezone. active is false when the schedule
// is nil, names an unknown timezone, has an unparseable window, or now falls
// outside every window. Unlike the stored cordon it does not depend on the
// evaluator having applied the window, so it answers "is the host inside a
// blackout window right now" from the rule alone.
func ActiveCordonWindow(schedule *inventory.CordonSchedule, now time.Time) (start, end time.Time, active bool) {
	if schedule == nil {
		return time.Time{}, time.Time{}, false
	}
	start, end, _, active, err := scheduleOccurrence(schedule, now)
	if err != nil {
		return time.Time{}, time.Time{}, false
	}
	return start, end, active
}

func hasWeekday(days []string, day time.Weekday) bool {
	for _, d := range days {
		if strings.EqualFold(d, day.String()[:3]) {
			return true
		}
	}
	return false
}

func evaluateInventoryCordonSchedule(ctx context.Context, database *sql.DB, host inventory.HostSpec, now time.Time) error {
	state, err := db.GetInventoryCordonScheduleState(ctx, database, host.Name)
	if err != nil {
		return err
	}
	if state != nil && now.Unix() >= state.End {
		if err := restoreAndClearInventoryCordonSchedule(ctx, database, host.Name, *state); err != nil {
			return err
		}
		state = nil
	}
	start, end, reason, active, err := scheduleOccurrence(host.CordonSchedule, now)
	if err != nil {
		return err
	}
	if !active {
		return nil
	}
	if state != nil {
		if state.Start != start.Unix() || state.Tombstone {
			return nil
		}
		cordoned, _, err := db.IsInventoryExecutionTargetCordoned(ctx, database, host.Name)
		if err != nil {
			return err
		}
		if !cordoned {
			// An automatic lift may release a pre-existing source-sync cordon.
			// The active schedule now takes ownership and must reapply its cordon.
			state.Restore = true
			state.Reason = reason
			if err := db.SetInventoryCordonScheduleState(ctx, database, host.Name, *state); err != nil {
				return err
			}
			if err := db.SetInventoryExecutionTargetCordoned(database, host.Name, true, state.Reason); err != nil {
				return err
			}
		}
		return nil
	}
	cordoned, _, err := db.IsInventoryExecutionTargetCordoned(ctx, database, host.Name)
	if err != nil {
		return err
	}
	state = &db.InventoryCordonScheduleState{Start: start.Unix(), End: end.Unix(), Restore: !cordoned, Reason: reason}
	if err := db.SetInventoryCordonScheduleState(ctx, database, host.Name, *state); err != nil {
		return err
	}
	if !cordoned {
		if err := db.SetInventoryExecutionTargetCordoned(database, host.Name, true, reason); err != nil {
			return err
		}
		oplog.Log("host.cordon_schedule.applied", oplog.WithHost(host.Name), oplog.WithDetail(fmt.Sprintf("%s; ends %s", reason, end.Format(time.RFC3339))))
	}
	return nil
}
