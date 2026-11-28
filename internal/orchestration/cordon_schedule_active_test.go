package orchestration

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/inventory"
)

// ActiveCordonWindow answers from the rule and the clock alone, in the
// schedule's timezone, including a window that crosses midnight.
func TestActiveCordonWindow(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Skipf("timezone data unavailable: %v", err)
	}
	schedule := &inventory.CordonSchedule{
		Timezone: "Asia/Shanghai",
		Windows: []inventory.CordonWindow{
			{Days: []string{"wed"}, Start: "09:00", End: "16:00"},
			{Days: []string{"thu"}, Start: "22:00", End: "02:00"}, // ends Friday 02:00
		},
	}
	at := func(day, hour, minute int) time.Time {
		return time.Date(2026, 12, day, hour, minute, 0, 0, shanghai) // 2 Dec 2026 is a Wednesday
	}
	for _, tc := range []struct {
		name    string
		now     time.Time
		active  bool
		wantEnd time.Time
	}{
		{"inside Wednesday", at(2, 10, 0), true, at(2, 16, 0)},
		{"window start is inside", at(2, 9, 0), true, at(2, 16, 0)},
		{"window end is outside", at(2, 16, 0), false, time.Time{}},
		{"before Wednesday window", at(2, 8, 59), false, time.Time{}},
		{"Thursday evening", at(3, 23, 0), true, at(4, 2, 0)},
		{"Friday small hours continue Thursday's window", at(4, 1, 0), true, at(4, 2, 0)},
		{"Friday after the window", at(4, 2, 30), false, time.Time{}},
		{"the same instant seen from UTC", at(2, 10, 0).UTC(), true, at(2, 16, 0)},
	} {
		_, end, active := ActiveCordonWindow(schedule, tc.now)
		if active != tc.active || (active && !end.Equal(tc.wantEnd)) {
			t.Errorf("%s: ActiveCordonWindow = active %t end %v, want active %t end %v", tc.name, active, end, tc.active, tc.wantEnd)
		}
	}
	if _, _, active := ActiveCordonWindow(nil, at(2, 10, 0)); active {
		t.Error("a nil schedule is active")
	}
	if _, _, active := ActiveCordonWindow(&inventory.CordonSchedule{Timezone: "Not/AZone", Windows: schedule.Windows}, at(2, 10, 0)); active {
		t.Error("a schedule with an unknown timezone is active")
	}
}
