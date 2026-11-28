package ops

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

// hostAdmissionRepublishInterval bounds how often an unacknowledged but
// already-published generation is re-sent to a receiver that is fresh yet has
// not applied it. Re-sending is idempotent; the bound only keeps a receiver
// whose command cursor is held from accumulating one copy per sync pass.
const hostAdmissionRepublishInterval = 5 * time.Minute

// hostAdmissionClock is the controller clock for admission evidence. Tests
// replace it to cross the republish interval deterministically.
var hostAdmissionClock = time.Now

// DeliverHostAdmission drives one inventory host's durable admission policy
// to its queue runner over the host's configured native queue transport (SSH
// command log or R2 inventory inbox) and records only exact receiver evidence.
//
// Delivery never depends on whether the host is cordoned: delivering the
// cordon is the drain fence. It never falls back to stop, restart or kill, and
// it never touches operator stop. A successful append is recorded as
// published, not applied; the policy is acknowledged only when a fresh runner
// state carries exactly this generation and policy. Transport failures,
// absent, stale or malformed runner state, and receivers older than queue
// protocol 7 leave the policy pending/unknown and are returned as errors.
func DeliverHostAdmission(ctx context.Context, database *sql.DB, host string, timeout time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	policy, err := db.GetInventoryHostAdmission(ctx, database, host)
	if err != nil {
		return fmt.Errorf("read admission policy for %s: %w", host, err)
	}
	if policy == nil {
		return nil
	}
	// An acknowledged open policy needs no re-verification: a receiver that
	// later lost its state also defaults to open admission. A cordon is
	// re-observed every pass so a receiver that lost it is detected.
	wasAcknowledged := policy.Delivery() == db.HostAdmissionDeliveryAcknowledged
	if !policy.Cordoned && wasAcknowledged {
		return nil
	}
	transport, err := queueTransportForHost(host)
	if err != nil {
		return recordHostAdmissionUnknown(ctx, database, host, err)
	}
	state, err := queueStateForUpdate(host, transport, timeout)
	if err != nil {
		return recordHostAdmissionUnknown(ctx, database, host, fmt.Errorf("observe admission receiver %s: %w", host, err))
	}
	now := hostAdmissionClock()
	if err := queueProtocolCompatibilityError(host, state, opsqueue.QueueProtocolVersionHostAdmission); err != nil {
		// No command is published: an older runner holds its cursor on a
		// command above its protocol, which would also stall later work.
		if recordErr := db.RecordInventoryHostAdmissionUnobserved(ctx, database, host, db.HostAdmissionObservationUnsupported, err.Error(), now); recordErr != nil {
			return recordErr
		}
		return fmt.Errorf("admission policy generation %d for %s is not enforced: %w", policy.Generation, host, err)
	}
	if state.AdmissionGeneration < 0 || (state.AdmissionGeneration == 0 && state.AdmissionCordoned) {
		return recordHostAdmissionUnknown(ctx, database, host, fmt.Errorf(
			"receiver on %s reports malformed admission state (generation %d, cordoned %t)",
			host, state.AdmissionGeneration, state.AdmissionCordoned))
	}
	acknowledged, err := db.RecordInventoryHostAdmissionObservation(ctx, database, host, state.AdmissionGeneration, state.AdmissionCordoned, now)
	if err != nil {
		return err
	}
	if acknowledged {
		return nil
	}
	// The observation may have raced a policy flip; deliver what is current.
	policy, err = db.GetInventoryHostAdmission(ctx, database, host)
	if err != nil || policy == nil {
		return err
	}
	if state.AdmissionGeneration >= policy.Generation {
		// The receiver holds a generation this ledger did not issue for the
		// current policy. Re-issue the unchanged policy above it; without
		// this the receiver would discard every delivery as stale.
		advanced, changed, err := db.AdvanceInventoryHostAdmissionPastReceiver(ctx, database, host,
			policy.Generation, policy.Cordoned, state.AdmissionGeneration, now)
		if err != nil {
			return fmt.Errorf("advance admission generation for %s: %w", host, err)
		}
		if advanced == nil {
			return nil
		}
		if changed {
			slog.Warn("re-issuing host admission above receiver generation",
				"host", host, "receiver_generation", state.AdmissionGeneration,
				"generation", advanced.Generation, "cordoned", advanced.Cordoned)
		}
		policy = advanced
		if state.AdmissionGeneration == policy.Generation && state.AdmissionCordoned == policy.Cordoned {
			// A concurrent writer already advanced to the receiver's pair.
			_, err := db.RecordInventoryHostAdmissionObservation(ctx, database, host, state.AdmissionGeneration, state.AdmissionCordoned, now)
			return err
		}
	}
	// A receiver that had acknowledged this generation and now freshly
	// reports otherwise lost it; it is re-sent at once. Otherwise a recent,
	// still-unapplied publication is left for the receiver to read.
	if !wasAcknowledged && policy.PublishedGeneration == policy.Generation && policy.PublishedAt != nil &&
		now.Sub(time.Unix(*policy.PublishedAt, 0)) < hostAdmissionRepublishInterval {
		return nil
	}
	command := opsqueue.NewHostAdmissionCommand(policy.Generation, policy.Cordoned)
	if err := appendQueueCommand(host, command, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
		return fmt.Errorf("publish admission policy generation %d to %s: %w", policy.Generation, host, err)
	}
	if _, err := db.RecordInventoryHostAdmissionPublished(ctx, database, host, policy.Generation, policy.Cordoned, now); err != nil {
		return err
	}
	return nil
}

// DeliverHostAdmissionPromptly makes one bounded delivery attempt for an
// entry point that has just committed a cordon change, and reports the
// resulting enforcement state. The committed cordon flag and generation are
// never changed or rolled back here. A failed or timed-out attempt is reported
// as unknown (or not enforced, for a runner below protocol 7) with its cause,
// and host sync retries it. The republish interval inside DeliverHostAdmission
// applies unchanged. It returns nil only for an open host that never had a
// recorded policy.
func DeliverHostAdmissionPromptly(ctx context.Context, database *sql.DB, host string, timeout time.Duration) *db.HostAdmissionEnforcement {
	if ctx == nil {
		ctx = context.Background()
	}
	deliveryErr := DeliverHostAdmission(ctx, database, host, timeout)
	policy, err := db.GetInventoryHostAdmission(ctx, database, host)
	if err != nil {
		return &db.HostAdmissionEnforcement{
			State:  db.HostAdmissionEnforcementUnknown,
			Reason: fmt.Sprintf("read admission policy for %s: %v", host, err),
		}
	}
	cordoned, _, err := db.IsInventoryExecutionTargetCordoned(ctx, database, host)
	if err != nil {
		enforcement := db.ClassifyHostAdmissionEnforcement(policy, policy != nil && policy.Cordoned)
		if enforcement == nil {
			enforcement = &db.HostAdmissionEnforcement{}
		}
		enforcement.State = db.HostAdmissionEnforcementUnknown
		enforcement.Reason = fmt.Sprintf("read placement cordon for %s: %v", host, err)
		return enforcement
	}
	enforcement := db.ClassifyHostAdmissionEnforcement(policy, cordoned)
	if deliveryErr == nil {
		return enforcement
	}
	if enforcement == nil {
		enforcement = &db.HostAdmissionEnforcement{Cordoned: cordoned}
	}
	if enforcement.State != db.HostAdmissionEnforcementNotEnforced {
		enforcement.State = db.HostAdmissionEnforcementUnknown
		enforcement.Reason = deliveryErr.Error()
	}
	return enforcement
}

// HostsAwaitingAdmissionDelivery returns cordoned inventory hosts whose cordon
// a sync pass should deliver or re-observe now, so that a host with no active
// work still receives it. Hosts acknowledged at the current generation are
// never returned, nor is any open host. See admissionDeliveryDue for the
// rate limit.
func HostsAwaitingAdmissionDelivery(ctx context.Context, database *sql.DB, now time.Time) ([]string, error) {
	admissions, err := db.ListCordonedInventoryHostAdmissions(ctx, database)
	if err != nil {
		return nil, fmt.Errorf("list cordoned host admission policies: %w", err)
	}
	var hosts []string
	for _, admission := range admissions {
		if admissionDeliveryDue(admission, now) {
			hosts = append(hosts, admission.Host)
		}
	}
	return hosts, nil
}

// admissionDeliveryDue decides whether an unacknowledged cordon needs a sync
// pass now. A generation never attempted since it was issued is due at once.
// After any attempt at this generation (a receiver read, whatever its outcome,
// or a publication) the host is due again only after
// hostAdmissionRepublishInterval, so an unreachable host, a host without a
// queue runner, or a runner below protocol 7 costs at most one read per
// interval. The one exception is a runner freshly read without the cordon
// after its last publication once the republish interval has passed since
// that publication: DeliverHostAdmission resends then, and the host is due
// without waiting a further interval from the read.
func admissionDeliveryDue(admission *db.InventoryHostAdmission, now time.Time) bool {
	if admission == nil || !admission.Cordoned || admission.AcknowledgedGeneration == admission.Generation {
		return false
	}
	var published, checked, last time.Time
	if admission.PublishedGeneration == admission.Generation && admission.PublishedAt != nil {
		published = time.Unix(*admission.PublishedAt, 0)
		last = published
	}
	if admission.ObservedAt != nil {
		checked = time.Unix(*admission.ObservedAt, 0)
		if checked.After(last) {
			last = checked
		}
	}
	if last.IsZero() || last.Before(time.Unix(admission.ChangedAt, 0)) {
		return true
	}
	if admission.Observation == db.HostAdmissionObservationObserved && !published.IsZero() &&
		published.Before(checked) && now.Sub(published) >= hostAdmissionRepublishInterval {
		return true
	}
	return now.Sub(last) >= hostAdmissionRepublishInterval
}

func recordHostAdmissionUnknown(ctx context.Context, database *sql.DB, host string, cause error) error {
	if err := db.RecordInventoryHostAdmissionUnobserved(ctx, database, host, db.HostAdmissionObservationUnknown, cause.Error(), hostAdmissionClock()); err != nil {
		return err
	}
	return cause
}
