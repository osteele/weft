package notify

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

func TestLifecycleHookReceivesVersionedEventOnce(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "test-host", t.TempDir(), "true", "review worker")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobProject(database, jobID, "agent-review-worker"); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobSubmitterSession(database, jobID, "agent-review-daemon/v1/state-a"); err != nil {
		t.Fatal(err)
	}
	exit := 0
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exit, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}

	out := filepath.Join(t.TempDir(), "events.jsonl")
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{{
		ID:      "capture",
		Command: []string{"sh", "-c", `cat >> "$1"; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"handled"}'`, "hook", out},
	}}}}
	dispatchLifecycleEvents(database, cfg, jobID, 0)
	dispatchLifecycleEvents(database, cfg, jobID, 0)

	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("hook deliveries = %d, want queued and terminal: %q", len(lines), data)
	}
	events := make([]db.JobLifecycleEvent, len(lines))
	for i, line := range lines {
		if err := json.Unmarshal([]byte(line), &events[i]); err != nil {
			t.Fatal(err)
		}
	}
	queued, terminal := events[0], events[1]
	if queued.EventKind != "job.status_changed" || queued.Status != db.StatusQueued || queued.EventSequence != 1 {
		t.Fatalf("queued event = %+v", queued)
	}
	if terminal.SchemaVersion != db.JobEventSchemaVersion || terminal.JobID != "wj"+strconv.FormatInt(jobID, 10) || terminal.EventKind != "job.terminal" || terminal.Status != db.StatusCompleted || terminal.EventSequence != 2 {
		t.Fatalf("terminal event = %+v", terminal)
	}
	if terminal.SubmitterSession != "agent-review-daemon/v1/state-a" || terminal.AttemptID == 0 || terminal.AttemptNumber == 0 {
		t.Fatalf("event identity = %+v", terminal)
	}
}

func TestLifecycleHookFailuresDoNotBlockSibling(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "test-host", t.TempDir(), "true", "review worker")
	if err != nil {
		t.Fatal(err)
	}
	exit := 0
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exit, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "handled")
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{
		{ID: "retrying", Command: []string{"sh", "-c", "cat >/dev/null; exit 2"}},
		{ID: "working", Command: []string{"sh", "-c", `cat >/dev/null; : > "$1"; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"handled"}'`, "hook", out}},
	}}}
	dispatchLifecycleEvents(database, cfg, jobID, 0)
	if _, err := os.Stat(out); err != nil {
		t.Fatalf("working hook did not run: %v", err)
	}
	states := map[string]string{}
	rows, err := database.Query(`SELECT hook_id, state FROM lifecycle_hook_deliveries`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, state string
		if err := rows.Scan(&id, &state); err != nil {
			t.Fatal(err)
		}
		states[id] = state
	}
	if states["retrying"] != "pending" || states["working"] != "delivered" {
		t.Fatalf("delivery states = %v", states)
	}
}

func TestLegacyNotificationIgnoresReservedAgentReviewSession(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "test-host", t.TempDir(), "true", "review worker")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobSubmitterSession(database, jobID, "agent-review-daemon/v1/state-a"); err != nil {
		t.Fatal(err)
	}
	exit := 0
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exit, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "legacy")
	cfg := &config.Config{Notifications: config.NotificationsConfig{Command: `: > "` + out + `"`}}
	dispatchLifecycleEvents(database, cfg, jobID, 0)
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("legacy notification ran for reserved session: %v", err)
	}
	var disposition string
	if err := database.QueryRow(`SELECT disposition FROM lifecycle_hook_deliveries WHERE hook_id = ?`, legacyNotificationHookID).Scan(&disposition); err != nil {
		t.Fatal(err)
	}
	if disposition != "ignored" {
		t.Fatalf("legacy disposition = %q, want ignored", disposition)
	}
}

// agePendingDeliveries makes every pending delivery of hookID due, with the
// given consecutive failed-attempt count and an event that occurred age ago.
func agePendingDeliveries(t *testing.T, database *sql.DB, hookID string, failedAttempts int, age time.Duration) {
	t.Helper()
	if _, err := database.Exec(`UPDATE lifecycle_hook_deliveries SET attempts = attempts + ?, failed_attempts = ?, next_attempt_at = 0 WHERE hook_id = ? AND state = 'pending'`, failedAttempts, failedAttempts, hookID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_lifecycle_events SET occurred_at = ?`, time.Now().Add(-age).Unix()); err != nil {
		t.Fatal(err)
	}
}

func deliveryRows(t *testing.T, database *sql.DB, hookID string) (states []string, errors []string) {
	t.Helper()
	rows, err := database.Query(`SELECT state, COALESCE(last_error, '') FROM lifecycle_hook_deliveries WHERE hook_id = ? ORDER BY event_id`, hookID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var state, lastError string
		if err := rows.Scan(&state, &lastError); err != nil {
			t.Fatal(err)
		}
		states = append(states, state)
		errors = append(errors, lastError)
	}
	return states, errors
}

func completedJob(t *testing.T, database *sql.DB) int64 {
	t.Helper()
	jobID, err := db.RecordQueued(database, "test-host", t.TempDir(), "true", "review worker")
	if err != nil {
		t.Fatal(err)
	}
	exit := 0
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exit, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	return jobID
}

func TestPersistentlyFailingDeliveryIsAbandoned(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := completedJob(t, database)
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{
		{ID: "failing", Command: []string{"sh", "-c", "cat >/dev/null; echo boom >&2; exit 2"}},
	}}}
	dispatchLifecycleEvents(database, cfg, jobID, 0)
	agePendingDeliveries(t, database, "failing", abandonAfterAttempts, abandonAfterAge+time.Hour)
	dispatchLifecycleEvents(database, cfg, jobID, 0)

	states, errors := deliveryRows(t, database, "failing")
	if len(states) != 2 {
		t.Fatalf("deliveries = %v, want queued and terminal", states)
	}
	for i, state := range states {
		if state != "rejected" {
			t.Fatalf("delivery state = %q, want rejected", state)
		}
		if !strings.Contains(errors[i], "consecutive failed attempts over 25h") || !strings.Contains(errors[i], "boom") {
			t.Fatalf("abandon reason = %q, want attempts and the hook's error", errors[i])
		}
	}
}

func TestFailingDeliveryIsRetainedUntilBothBoundsPass(t *testing.T) {
	cases := []struct {
		name     string
		attempts int
		age      time.Duration
	}{
		{"few failures", abandonAfterAttempts - 2, abandonAfterAge + time.Hour},
		{"recent event", abandonAfterAttempts * 10, abandonAfterAge - time.Hour},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID := completedJob(t, database)
			cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{
				{ID: "failing", Command: []string{"sh", "-c", "cat >/dev/null; exit 2"}},
			}}}
			dispatchLifecycleEvents(database, cfg, jobID, 0)
			agePendingDeliveries(t, database, "failing", tc.attempts, tc.age)
			dispatchLifecycleEvents(database, cfg, jobID, 0)
			states, _ := deliveryRows(t, database, "failing")
			for _, state := range states {
				if state != "pending" {
					t.Fatalf("delivery state = %q, want pending", state)
				}
			}
		})
	}
}

func TestAcknowledgedRetryIsAbandonedOnlyAfterMaxPendingAge(t *testing.T) {
	cases := []struct {
		name string
		age  time.Duration
		want string
	}{
		{"within a week", maxPendingAge - time.Hour, "pending"},
		{"past a week", maxPendingAge + time.Hour, "rejected"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID := completedJob(t, database)
			cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{{
				ID:      "waiting",
				Command: []string{"sh", "-c", `cat >/dev/null; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"retry","detail":"still waiting"}'`},
			}}}}
			dispatchLifecycleEvents(database, cfg, jobID, 0)
			if _, err := database.Exec(`UPDATE lifecycle_hook_deliveries SET attempts = 500, next_attempt_at = 0`); err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_lifecycle_events SET occurred_at = ?`, time.Now().Add(-tc.age).Unix()); err != nil {
				t.Fatal(err)
			}
			dispatchLifecycleEvents(database, cfg, jobID, 0)
			states, errors := deliveryRows(t, database, "waiting")
			for i, state := range states {
				if state != tc.want {
					t.Fatalf("delivery state = %q, want %s", state, tc.want)
				}
				if tc.want == "rejected" && !strings.Contains(errors[i], "still pending 7d after its event") {
					t.Fatalf("abandon reason = %q, want the pending age", errors[i])
				}
			}
		})
	}
}

func TestHookRequestedRetryDelayIsAFloor(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := completedJob(t, database)
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{{
		ID:      "eager",
		Command: []string{"sh", "-c", `cat >/dev/null; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"retry","retry_after_seconds":2}'`},
	}}}}
	dispatchLifecycleEvents(database, cfg, jobID, 0)
	if _, err := database.Exec(`UPDATE lifecycle_hook_deliveries SET attempts = 100, next_attempt_at = 0`); err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	dispatchLifecycleEvents(database, cfg, jobID, 0)
	var next int64
	if err := database.QueryRow(`SELECT MIN(next_attempt_at) FROM lifecycle_hook_deliveries WHERE hook_id = 'eager'`).Scan(&next); err != nil {
		t.Fatal(err)
	}
	if delay := time.Unix(next, 0).Sub(before); delay < deliveryBackoff(100, false)-time.Second {
		t.Fatalf("next attempt in %s after a 2s request at attempt 101, want at least the %s backoff", delay, deliveryBackoff(100, false))
	}
}

func TestFailureAfterAcknowledgedRetriesIsNotAbandoned(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := completedJob(t, database)
	marker := filepath.Join(t.TempDir(), "fail")
	// The hook acknowledges retry until the marker exists, then fails.
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{{
		ID:      "flaky",
		Command: []string{"sh", "-c", `cat >/dev/null; if [ -e "$1" ]; then exit 2; fi; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"retry"}'`, "hook", marker},
	}}}}
	dispatchLifecycleEvents(database, cfg, jobID, 0)
	for range abandonAfterAttempts * 2 {
		if _, err := database.Exec(`UPDATE lifecycle_hook_deliveries SET next_attempt_at = 0`); err != nil {
			t.Fatal(err)
		}
		dispatchLifecycleEvents(database, cfg, jobID, 0)
	}
	if _, err := database.Exec(`UPDATE job_lifecycle_events SET occurred_at = ?`, time.Now().Add(-2*abandonAfterAge).Unix()); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE lifecycle_hook_deliveries SET next_attempt_at = 0`); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	dispatchLifecycleEvents(database, cfg, jobID, 0)

	states, _ := deliveryRows(t, database, "flaky")
	for _, state := range states {
		if state != "pending" {
			t.Fatalf("delivery state = %q after one failure following acknowledged retries, want pending", state)
		}
	}
	var failed int
	if err := database.QueryRow(`SELECT MAX(failed_attempts) FROM lifecycle_hook_deliveries WHERE hook_id = 'flaky'`).Scan(&failed); err != nil {
		t.Fatal(err)
	}
	if failed != 1 {
		t.Fatalf("failed_attempts = %d, want 1", failed)
	}
}

func TestDeliveryBackoffCeilings(t *testing.T) {
	if got := deliveryBackoff(100, false); got != 128*time.Second {
		t.Fatalf("acknowledged retry ceiling = %s, want 2m8s", got)
	}
	if got := deliveryBackoff(100, true); got != 1024*time.Second {
		t.Fatalf("failure ceiling = %s, want 17m4s", got)
	}
	if got := deliveryBackoff(0, true); got != time.Second {
		t.Fatalf("first backoff = %s, want 1s", got)
	}
}

func TestFocusedDispatchLeavesOtherJobsBacklogToTheDaemon(t *testing.T) {
	database := db.SetupTestDB(t)
	out := filepath.Join(t.TempDir(), "events.jsonl")
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{{
		ID:      "capture",
		Command: []string{"sh", "-c", `cat >> "$1"; echo >> "$1"; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"handled"}'`, "hook", out},
	}}}}
	// Register the hook before either job's events exist.
	if _, err := db.ClaimLifecycleHookDeliveries(database, "capture", 0, 0, time.Now().Add(-time.Minute), time.Minute, 1); err != nil {
		t.Fatal(err)
	}
	backlogJob := completedJob(t, database)
	focusJob := completedJob(t, database)

	dispatchLifecycleEvents(database, cfg, focusJob, 0)
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `"job_id":"wj`+strconv.FormatInt(backlogJob, 10)+`"`) {
		t.Fatalf("focused dispatch delivered another job's events: %s", data)
	}
	if !strings.Contains(string(data), `"job_id":"wj`+strconv.FormatInt(focusJob, 10)+`"`) {
		t.Fatalf("focused dispatch did not deliver its own job's events: %s", data)
	}

	DispatchLifecycleEvents(database, cfg, 0)
	data, err = os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"job_id":"wj`+strconv.FormatInt(backlogJob, 10)+`"`) {
		t.Fatalf("backlog dispatch did not deliver the other job's events: %s", data)
	}
}

func TestDispatchBudgetDefersRemainingDeliveries(t *testing.T) {
	database := db.SetupTestDB(t)
	completedJob(t, database)
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{{
		ID:      "slow",
		Command: []string{"sh", "-c", `cat >/dev/null; sleep 0.3; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"handled"}'`},
	}}}}
	if _, err := db.ClaimLifecycleHookDeliveries(database, "slow", 0, 0, time.Now().Add(-time.Minute), time.Minute, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE lifecycle_hook_registrations SET registered_at = 0`); err != nil {
		t.Fatal(err)
	}

	summary := DispatchLifecycleEvents(database, cfg, 100*time.Millisecond)
	if summary.Delivered != 1 || !summary.Deferred {
		t.Fatalf("summary = %+v, want one delivery then deferral", summary)
	}
	states, _ := deliveryRows(t, database, "slow")
	if len(states) != 2 || states[0] == states[1] {
		t.Fatalf("delivery states = %v, want one delivered and one pending", states)
	}

	summary = DispatchLifecycleEvents(database, cfg, 0)
	if summary.Delivered != 1 || summary.Deferred {
		t.Fatalf("unbounded summary = %+v, want the remaining delivery", summary)
	}
}

func TestDispatchBudgetBoundsTheWholeCall(t *testing.T) {
	database := db.SetupTestDB(t)
	completedJob(t, database)
	slow := []string{"sh", "-c", `cat >/dev/null; sleep 0.3; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"handled"}'`}
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{
		{ID: "slow-a", Command: slow},
		{ID: "slow-b", Command: slow},
		{ID: "slow-c", Command: slow},
	}}}
	for _, hook := range cfg.Events.Hooks {
		if _, err := db.ClaimLifecycleHookDeliveries(database, hook.ID, 0, 0, time.Now(), time.Minute, 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := database.Exec(`UPDATE lifecycle_hook_registrations SET registered_at = 0`); err != nil {
		t.Fatal(err)
	}

	// Each hook's own share (50ms) would admit one 300ms call per hook; the
	// call deadline admits only the first.
	summary := DispatchLifecycleEvents(database, cfg, 150*time.Millisecond)
	if summary.Delivered != 1 || !summary.Deferred {
		t.Fatalf("summary = %+v, want one delivery across all hooks, then deferral", summary)
	}
}

func TestDeliveryLeaseOutlastsTheLongestHookInvocation(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := completedJob(t, database)
	now := time.Now()
	first, err := db.ClaimLifecycleHookDeliveries(database, "slow", jobID, jobID, now, deliveryLease, 1)
	if err != nil || len(first) != 1 {
		t.Fatalf("first claim = %v, %v", first, err)
	}
	// A second dispatcher arrives just after the longest invocation the
	// first could still be running.
	second, err := db.ClaimLifecycleHookDeliveries(database, "slow", jobID, jobID, now.Add(maxCommandTimeout+time.Second), deliveryLease, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, delivery := range second {
		if delivery.Event.EventID == first[0].Event.EventID {
			t.Fatalf("event %s reclaimed while its first invocation could still be running", delivery.Event.EventID)
		}
	}
	if won, err := db.FinishLifecycleHookDelivery(database, first[0].Event.EventID, "slow", first[0].LeaseToken, "handled", "", now.Add(maxCommandTimeout), 0); err != nil || !won {
		t.Fatalf("first invocation's acknowledgement = %v, %v, want recorded", won, err)
	}
}

func TestSettleLegacyNotificationsClosesPassedOpportunities(t *testing.T) {
	database := db.SetupTestDB(t)
	cfg := &config.Config{Notifications: config.NotificationsConfig{Command: `echo notifier broke >&2; exit 3`}}
	// Register the legacy hook before any job exists.
	if _, err := db.ClaimLifecycleHookDeliveries(database, legacyNotificationHookID, 0, -1, time.Now().Add(-time.Hour), time.Minute, 1); err != nil {
		t.Fatal(err)
	}
	neverDispatched, err := db.RecordQueued(database, "test-host", t.TempDir(), "true", "never dispatched")
	if err != nil {
		t.Fatal(err)
	}
	failed := completedJob(t, database)
	// The terminal transition's one dispatch: the command fails.
	dispatchLifecycleEvents(database, cfg, failed, 0)
	if _, err := database.Exec(`UPDATE job_lifecycle_events SET occurred_at = ?`, time.Now().Add(-2*legacyDeliveryWindow).Unix()); err != nil {
		t.Fatal(err)
	}
	recent, err := db.RecordQueued(database, "test-host", t.TempDir(), "true", "recent")
	if err != nil {
		t.Fatal(err)
	}
	// Materialize the recent job's delivery without dispatching it.
	if _, err := db.ClaimLifecycleHookDeliveries(database, legacyNotificationHookID, 0, -1, time.Now(), time.Minute, 1); err != nil {
		t.Fatal(err)
	}

	if _, err := SettleLegacyNotifications(database, time.Now()); err != nil {
		t.Fatal(err)
	}

	rows, err := database.Query(`
		SELECT e.job_id, e.event_kind, d.state, COALESCE(d.disposition, ''), COALESCE(d.last_error, '')
		FROM lifecycle_hook_deliveries d JOIN job_lifecycle_events e USING (event_id)
		WHERE d.hook_id = ?`, legacyNotificationHookID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var jobID int64
		var kind, state, disposition, lastError string
		if err := rows.Scan(&jobID, &kind, &state, &disposition, &lastError); err != nil {
			t.Fatal(err)
		}
		seen++
		switch {
		case jobID == recent:
			if state != "pending" {
				t.Errorf("recent delivery state = %q, want pending inside the window", state)
			}
		case jobID == neverDispatched:
			if state != "delivered" || disposition != "ignored" || !strings.Contains(lastError, "did not happen") {
				t.Errorf("never-dispatched delivery = %s/%s %q, want ignored with the reason", state, disposition, lastError)
			}
		case jobID == failed && kind == "job.terminal":
			if state != "rejected" || !strings.Contains(lastError, "notifier broke") {
				t.Errorf("failed delivery = %s/%s %q, want rejected keeping the command's error", state, disposition, lastError)
			}
		}
	}
	if seen < 4 {
		t.Fatalf("legacy deliveries seen = %d, want at least four", seen)
	}
}

func TestSettleLegacyNotificationsNamesAnInterruptedDispatch(t *testing.T) {
	database := db.SetupTestDB(t)
	if _, err := db.ClaimLifecycleHookDeliveries(database, legacyNotificationHookID, 0, -1, time.Now().Add(-time.Hour), time.Minute, 1); err != nil {
		t.Fatal(err)
	}
	jobID := completedJob(t, database)
	// A dispatcher claims the delivery and stops before recording an outcome.
	claimedAt := time.Now().Add(-2 * legacyDeliveryWindow)
	if _, err := db.ClaimLifecycleHookDeliveries(database, legacyNotificationHookID, jobID, jobID, claimedAt, time.Minute, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_lifecycle_events SET occurred_at = ?`, claimedAt.Unix()); err != nil {
		t.Fatal(err)
	}

	if _, err := SettleLegacyNotifications(database, time.Now()); err != nil {
		t.Fatal(err)
	}
	states, errors := deliveryRows(t, database, legacyNotificationHookID)
	if len(states) == 0 {
		t.Fatal("no legacy deliveries")
	}
	for i, state := range states {
		if state != "rejected" || !strings.Contains(errors[i], "interrupted") {
			t.Fatalf("interrupted delivery = %s %q, want rejected naming the interruption", state, errors[i])
		}
	}
}
