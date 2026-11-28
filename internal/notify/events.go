package notify

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/sessioninbox"
)

const (
	HookAckSchemaVersion     = "weft-hook-ack/v1"
	legacyNotificationHookID = "notifications/legacy"
	agentReviewSessionPrefix = "agent-review-daemon/"
	maxDeliveryBatch         = 64
	maxHookOutputBytes       = 64 << 10
	// A delivery whose hook keeps failing without acknowledging is abandoned
	// only once both bounds pass, so a hook that is down for an afternoon
	// still receives its backlog when it recovers. The attempt bound counts
	// consecutive failures; an acknowledged retry resets it.
	abandonAfterAttempts = 32
	abandonAfterAge      = 24 * time.Hour
	// A delivery still unresolved this long after its event is abandoned
	// whatever the hook answers. A consumer that keeps answering retry for a
	// week is stuck, not behind.
	maxPendingAge = 7 * 24 * time.Hour
)

// legacyDeliveryWindow is how long after its event a legacy notification
// delivery can still be dispatched by the transition that recorded it. The
// daemon never runs the legacy command, so a delivery left pending past this
// window has had its only chance.
const legacyDeliveryWindow = time.Hour

// SettleLegacyNotifications closes existing legacy notification deliveries
// whose only delivery opportunity has passed: never-attempted ones as ignored,
// failed ones as rejected with the command's error. It does not run the command
// or create audit rows for jobs whose transitions never dispatched.
func SettleLegacyNotifications(database *sql.DB, now time.Time) (int64, error) {
	return db.SettleLifecycleHookDeliveriesBefore(database, legacyNotificationHookID, now.Add(-legacyDeliveryWindow), now,
		"the legacy notification runs only when its job's terminal transition dispatches it, and that did not happen",
		"the legacy notification's dispatch was interrupted before its outcome was recorded")
}

// deliveryLease outlasts the longest hook invocation plus claim and
// completion overhead, so no other dispatcher can reclaim an event while its
// hook is still running and void that invocation's acknowledgement.
const deliveryLease = maxCommandTimeout + 30*time.Second

type eventHook struct {
	id      string
	command []string
	legacy  string
}

type hookAcknowledgement struct {
	SchemaVersion     string `json:"schema_version"`
	Disposition       string `json:"disposition"`
	Detail            string `json:"detail,omitempty"`
	RetryAfterSeconds int    `json:"retry_after_seconds,omitempty"`
}

// DispatchSummary reports one dispatch call. Deferred means the budget ran
// out before some hook's due deliveries were exhausted or checked; anything
// left stays pending for the next call.
type DispatchSummary struct {
	Delivered int
	Deferred  bool
}

// DispatchLifecycleEvents delivers due events independently to each
// configured hook. A positive budget bounds the call: no hook claims a
// delivery after the budget has elapsed, and each hook also stops at an equal
// share measured from when it starts, so one slow hook cannot take every
// sibling's turn. The invocation in flight at the deadline can overrun it by
// up to the command timeout; a hook whose predecessors overran gets less than
// its share.
func DispatchLifecycleEvents(database *sql.DB, cfg *config.Config, budget time.Duration) DispatchSummary {
	return dispatchLifecycleEvents(database, cfg, 0, budget)
}

// dispatchLifecycleEvents delivers one job's events when focusJobID is set,
// and every hook's due backlog otherwise. A focused call runs inside the sync
// or command that committed the transition, so it must not wait on other
// jobs' deliveries; the daemon drains the backlog under a budget.
func dispatchLifecycleEvents(database *sql.DB, cfg *config.Config, focusJobID int64, budget time.Duration) DispatchSummary {
	var summary DispatchSummary
	hooks := configuredHooks(cfg)
	var callDeadline time.Time
	if budget > 0 {
		callDeadline = time.Now().Add(budget)
	}
	for _, hook := range hooks {
		claimJobID := focusJobID
		deadline := callDeadline
		if budget > 0 {
			if share := time.Now().Add(budget / time.Duration(len(hooks))); share.Before(deadline) {
				deadline = share
			}
		}
		claimCtx := context.Background()
		var cancel context.CancelFunc
		if !deadline.IsZero() {
			claimCtx, cancel = context.WithDeadline(claimCtx, deadline)
		}
		for range maxDeliveryBatch {
			now := time.Now()
			if !deadline.IsZero() && !now.Before(deadline) {
				summary.Deferred = true
				break
			}
			deliveries, err := db.ClaimLifecycleHookDeliveries(claimCtx, database, hook.id, focusJobID, claimJobID, now, deliveryLease, 1)
			if err != nil {
				if claimCtx.Err() != nil {
					summary.Deferred = true
				} else {
					slog.Warn("notify: claim lifecycle hook deliveries", "component", "notify", "hook_id", hook.id, "error", err)
				}
				break
			}
			if len(deliveries) == 0 {
				break
			}
			delivery := deliveries[0]
			summary.Delivered++
			outcome := deliverLifecycleEvent(database, hook, delivery)
			finishedAt := time.Now()
			disposition, detail, retryAfter := outcome.disposition, outcome.detail, outcome.retryAfter
			eventAge := finishedAt.Sub(time.Unix(delivery.Event.OccurredAt, 0))
			if disposition == "retry" {
				var reason string
				switch {
				case outcome.failed && shouldAbandonDelivery(delivery, finishedAt):
					reason = fmt.Sprintf("weft abandoned delivery after %d consecutive failed attempts over %dh: %s",
						delivery.FailedAttempts+1, int(eventAge.Hours()), detail)
				case eventAge >= maxPendingAge:
					reason = fmt.Sprintf("weft abandoned delivery still pending %dd after its event, after %d attempts: %s",
						int(eventAge.Hours()/24), delivery.Attempts, detail)
				}
				if reason != "" {
					disposition, detail = "rejected", reason
					slog.Warn("notify: abandoned lifecycle hook delivery", "component", "notify", "hook_id", hook.id, "event_id", delivery.Event.EventID, "job_id", delivery.Event.JobID, "attempts", delivery.Attempts, "failed_attempts", delivery.FailedAttempts+1)
				}
			}
			if disposition == "retry" && outcome.failed {
				retryAfter = deliveryBackoff(delivery.FailedAttempts+1, true)
				if _, err := db.RecordLifecycleHookFailure(database, delivery, detail, finishedAt, retryAfter); err != nil {
					slog.Warn("notify: record lifecycle hook failure", "component", "notify", "hook_id", hook.id, "event_id", delivery.Event.EventID, "error", err)
				}
				continue
			}
			if disposition == "retry" {
				// The hook's requested delay, already capped at five minutes,
				// is a floor: a hook that keeps asking to be called back in two
				// seconds is spaced out like any other repeated retry.
				retryAfter = max(retryAfter, deliveryBackoff(delivery.Attempts, false))
				if _, err := db.RecordLifecycleHookRetry(database, delivery, detail, finishedAt, retryAfter); err != nil {
					slog.Warn("notify: record lifecycle hook retry", "component", "notify", "hook_id", hook.id, "event_id", delivery.Event.EventID, "error", err)
				}
				continue
			}
			if _, err := db.FinishLifecycleHookDelivery(database, delivery.Event.EventID, hook.id, delivery.LeaseToken, disposition, detail, finishedAt, 0); err != nil {
				slog.Warn("notify: finish lifecycle hook delivery", "component", "notify", "hook_id", hook.id, "event_id", delivery.Event.EventID, "error", err)
			}
		}
		if cancel != nil {
			cancel()
		}
	}
	return summary
}

func configuredHooks(cfg *config.Config) []eventHook {
	if cfg == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(cfg.Events.Hooks)+1)
	hooks := make([]eventHook, 0, len(cfg.Events.Hooks)+1)
	if command := strings.TrimSpace(cfg.Notifications.Command); command != "" {
		seen[legacyNotificationHookID] = struct{}{}
		hooks = append(hooks, eventHook{id: legacyNotificationHookID, legacy: command})
	}
	for _, configured := range cfg.Events.Hooks {
		id := strings.TrimSpace(configured.ID)
		if id == "" {
			slog.Warn("notify: ignoring lifecycle hook with empty id", "component", "notify")
			continue
		}
		if id == legacyNotificationHookID {
			slog.Warn("notify: lifecycle hook uses reserved id", "component", "notify", "hook_id", id)
			continue
		}
		if _, duplicate := seen[id]; duplicate {
			slog.Warn("notify: duplicate lifecycle hook id", "component", "notify", "hook_id", id)
			continue
		}
		if len(configured.Command) == 0 || strings.TrimSpace(configured.Command[0]) == "" {
			slog.Warn("notify: ignoring lifecycle hook with empty command", "component", "notify", "hook_id", id)
			continue
		}
		command := append([]string(nil), configured.Command...)
		command[0] = strings.TrimSpace(command[0])
		seen[id] = struct{}{}
		hooks = append(hooks, eventHook{id: id, command: command})
	}
	return hooks
}

// hookOutcome is one invocation's result. failed marks an invocation that
// produced no valid acknowledgement, as distinct from a hook that answered
// "retry".
type hookOutcome struct {
	disposition string
	detail      string
	retryAfter  time.Duration
	failed      bool
}

func acknowledged(disposition, detail string, retryAfter time.Duration) hookOutcome {
	return hookOutcome{disposition: disposition, detail: detail, retryAfter: retryAfter}
}

func failedInvocation(detail string) hookOutcome {
	return hookOutcome{disposition: "retry", detail: detail, failed: true}
}

func deliverLifecycleEvent(database *sql.DB, hook eventHook, delivery db.LifecycleHookDelivery) hookOutcome {
	if hook.legacy != "" {
		if strings.HasPrefix(delivery.Event.SubmitterSession, agentReviewSessionPrefix) {
			return acknowledged("ignored", "reserved agent-review submitter session", 0)
		}
		job, err := db.GetJobByID(database, delivery.Event.JobNumericID)
		if err != nil || job == nil {
			return failedInvocation(fmt.Sprintf("load job: %v", err))
		}
		// The compatibility hook remains a job-completion hook even though the
		// durable event substrate can carry other lifecycle event kinds.
		if delivery.Event.EventKind != "job.terminal" || job.LatestRunID == nil || *job.LatestRunID != delivery.Event.AttemptID {
			return acknowledged("ignored", "not the authoritative terminal attempt", 0)
		}
		query, err := sessioninbox.Load(database, job.Project, delivery.Event.SubmitterSession, time.Now())
		if err != nil {
			slog.Warn("notify: unprocessed session inbox lookup failed", "component", "notify", "job_id", job.ID, "error", err)
		}
		if err := run(hook.legacy, job, delivery.Event.Status, job.ExitCode, delivery.Event.SubmitterSession, sessioninbox.FormatReminder(query)); err != nil {
			return failedInvocation(err.Error())
		}
		return acknowledged("handled", "", 0)
	}

	payload, err := json.Marshal(delivery.Event)
	if err != nil {
		return acknowledged("rejected", fmt.Sprintf("encode event: %v", err), 0)
	}
	payload = append(payload, '\n')
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout())
	defer cancel()
	command := exec.CommandContext(ctx, hook.command[0], hook.command[1:]...)
	command.Env = append(os.Environ(),
		"WEFT_EVENT_ID="+delivery.Event.EventID,
		"WEFT_JOB_ID="+delivery.Event.JobID,
		"WEFT_JOB_SUBMITTER_SESSION="+delivery.Event.SubmitterSession,
	)
	command.Stdin = bytes.NewReader(payload)
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	command.Stdout = &limitedWriter{writer: &stdout, remaining: maxHookOutputBytes}
	command.Stderr = &limitedWriter{writer: &stderr, remaining: maxHookOutputBytes}
	if err := command.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = strings.TrimSpace(stdout.String())
		}
		return failedInvocation(fmt.Sprintf("hook command: %v: %s", err, detail))
	}
	ack, err := decodeHookAcknowledgement(stdout.Bytes())
	if err != nil {
		return failedInvocation(err.Error())
	}
	retryAfter := time.Duration(ack.RetryAfterSeconds) * time.Second
	if retryAfter > 5*time.Minute {
		retryAfter = 5 * time.Minute
	}
	return acknowledged(ack.Disposition, ack.Detail, retryAfter)
}

func decodeHookAcknowledgement(data []byte) (hookAcknowledgement, error) {
	var ack hookAcknowledgement
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(&ack); err != nil {
		return ack, fmt.Errorf("decode hook acknowledgement: %w", err)
	}
	var extra objectSentinel
	if err := decoder.Decode(&extra); err != io.EOF {
		return ack, fmt.Errorf("decode hook acknowledgement: trailing data")
	}
	if ack.SchemaVersion != HookAckSchemaVersion {
		return ack, fmt.Errorf("hook acknowledgement schema %q, want %q", ack.SchemaVersion, HookAckSchemaVersion)
	}
	switch ack.Disposition {
	case "handled", "ignored", "retry", "rejected":
	default:
		return ack, fmt.Errorf("hook acknowledgement disposition %q is invalid", ack.Disposition)
	}
	if ack.RetryAfterSeconds < 0 {
		return ack, fmt.Errorf("hook acknowledgement retry_after_seconds must be nonnegative")
	}
	return ack, nil
}

type objectSentinel struct{}

type limitedWriter struct {
	writer    io.Writer
	remaining int
}

func (w *limitedWriter) Write(data []byte) (int, error) {
	original := len(data)
	if w.remaining > 0 {
		chunk := data
		if len(chunk) > w.remaining {
			chunk = chunk[:w.remaining]
		}
		_, _ = w.writer.Write(chunk)
		w.remaining -= len(chunk)
	}
	return original, nil
}

// deliveryBackoff spaces retries exponentially. A failing invocation can hold
// the dispatcher for the full command timeout, so failures back off to a
// longer ceiling than a hook's own retry acknowledgement.
func deliveryBackoff(attempt int, failed bool) time.Duration {
	ceiling := 8
	if failed {
		ceiling = 11
	}
	if attempt < 1 {
		attempt = 1
	}
	if attempt > ceiling {
		attempt = ceiling
	}
	return time.Duration(1<<(attempt-1)) * time.Second
}

// shouldAbandonDelivery is asked after a failed invocation, which counts toward
// the consecutive-failure bound along with the ones already recorded.
func shouldAbandonDelivery(delivery db.LifecycleHookDelivery, now time.Time) bool {
	return delivery.FailedAttempts+1 >= abandonAfterAttempts &&
		now.Sub(time.Unix(delivery.Event.OccurredAt, 0)) >= abandonAfterAge
}
