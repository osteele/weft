package ops

import (
	"database/sql"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

func awaitingAdmission(t *testing.T, database *sql.DB, now time.Time) []string {
	t.Helper()
	hosts, err := HostsAwaitingAdmissionDelivery(t.Context(), database, now)
	if err != nil {
		t.Fatal(err)
	}
	return hosts
}

func requireAwaiting(t *testing.T, hosts []string, host string, want bool, when string) {
	t.Helper()
	if got := slices.Contains(hosts, host); got != want {
		t.Fatalf("%s selected=%t at %s, want %t (selected %v)", host, got, when, want, hosts)
	}
}

// Idle cordoned hosts are selected for delivery from persisted evidence alone:
// at once when never attempted at the current generation, then at most once
// per republish interval, immediately again when a runner that held the cordon
// was freshly read without it after the interval since its publication, and
// never once acknowledged. Open hosts are never selected.
func TestHostsAwaitingAdmissionDeliveryHonorsTheResendLimit(t *testing.T) {
	database := db.SetupTestDB(t)
	ctx := t.Context()
	interval := hostAdmissionRepublishInterval
	cordon := func(host string) {
		t.Helper()
		if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
			t.Fatal(err)
		}
	}
	// base follows every changed_at the setters record.
	base := time.Now().Add(time.Minute).Truncate(time.Second)
	observe := func(host string, generation int64, cordoned bool, at time.Time) {
		t.Helper()
		if _, err := db.RecordInventoryHostAdmissionObservation(ctx, database, host, generation, cordoned, at); err != nil {
			t.Fatal(err)
		}
	}
	publish := func(host string, generation int64, at time.Time) {
		t.Helper()
		if ok, err := db.RecordInventoryHostAdmissionPublished(ctx, database, host, generation, true, at); err != nil || !ok {
			t.Fatalf("publish %s: %t, %v", host, ok, err)
		}
	}

	cordon("idle-new")

	cordon("idle-published")
	observe("idle-published", 0, false, base)
	publish("idle-published", 1, base)

	cordon("idle-acked")
	observe("idle-acked", 0, false, base)
	publish("idle-acked", 1, base)
	observe("idle-acked", 1, true, base.Add(time.Minute))

	cordon("idle-lost")
	observe("idle-lost", 0, false, base)
	publish("idle-lost", 1, base)
	observe("idle-lost", 1, true, base.Add(time.Minute))

	cordon("idle-unknown")
	if err := db.RecordInventoryHostAdmissionUnobserved(ctx, database, "idle-unknown", db.HostAdmissionObservationUnknown, "connection refused", base); err != nil {
		t.Fatal(err)
	}

	cordon("idle-legacy")
	if err := db.RecordInventoryHostAdmissionUnobserved(ctx, database, "idle-legacy", db.HostAdmissionObservationUnsupported, "protocol 6", base); err != nil {
		t.Fatal(err)
	}

	cordon("idle-released")
	if err := db.SetInventoryExecutionTargetCordonedManually(database, "idle-released", false, ""); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertInventoryExecutionTarget(database, "idle-never-cordoned"); err != nil {
		t.Fatal(err)
	}

	within := base.Add(time.Minute)
	hosts := awaitingAdmission(t, database, within)
	requireAwaiting(t, hosts, "idle-new", true, "first attempt")
	for _, host := range []string{"idle-published", "idle-unknown", "idle-legacy"} {
		requireAwaiting(t, hosts, host, false, "within the resend limit")
	}
	requireAwaiting(t, hosts, "idle-acked", false, "acknowledged")
	requireAwaiting(t, hosts, "idle-lost", false, "acknowledged before the loss")
	requireAwaiting(t, hosts, "idle-released", false, "open")
	requireAwaiting(t, hosts, "idle-never-cordoned", false, "open")

	after := base.Add(interval)
	hosts = awaitingAdmission(t, database, after)
	for _, host := range []string{"idle-new", "idle-published", "idle-unknown", "idle-legacy"} {
		requireAwaiting(t, hosts, host, true, "after the resend limit")
	}
	requireAwaiting(t, hosts, "idle-acked", false, "acknowledged, after the limit")
	requireAwaiting(t, hosts, "idle-released", false, "open, after the limit")
	requireAwaiting(t, hosts, "idle-never-cordoned", false, "open, after the limit")

	// The runner is freshly read without the cordon it had acknowledged, and
	// the resend in that pass failed: selected again at once, although the
	// read was a second ago.
	lostAt := base.Add(interval + time.Minute)
	observe("idle-lost", 0, false, lostAt)
	hosts = awaitingAdmission(t, database, lostAt.Add(time.Second))
	requireAwaiting(t, hosts, "idle-lost", true, "after a lost acknowledgment")
	// Positive control for the same timing: an unreadable host read a
	// second ago is not selected.
	if err := db.RecordInventoryHostAdmissionUnobserved(ctx, database, "idle-unknown", db.HostAdmissionObservationUnknown, "connection refused", lostAt); err != nil {
		t.Fatal(err)
	}
	hosts = awaitingAdmission(t, database, lostAt.Add(time.Second))
	requireAwaiting(t, hosts, "idle-unknown", false, "one second after an unknown read")
	requireAwaiting(t, hosts, "idle-lost", true, "after a lost acknowledgment")
}

// A new generation was never attempted, however recent the previous
// generation's attempt.
func TestHostsAwaitingAdmissionDeliverySelectsNewGenerationAtOnce(t *testing.T) {
	database := db.SetupTestDB(t)
	ctx := t.Context()
	const host = "idle-reflipped"
	if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
		t.Fatal(err)
	}
	// Generation 1 was issued ten minutes ago and last tried two minutes ago.
	if _, err := database.ExecContext(ctx, `UPDATE inventory_host_admission SET changed_at = ? WHERE host = ?`,
		time.Now().Add(-10*time.Minute).Unix(), host); err != nil {
		t.Fatal(err)
	}
	attempt := time.Now().Add(-2 * time.Minute)
	if err := db.RecordInventoryHostAdmissionUnobserved(ctx, database, host, db.HostAdmissionObservationUnknown, "connection refused", attempt); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(time.Second)
	requireAwaiting(t, awaitingAdmission(t, database, now), host, false, "within the limit at generation 1")

	if err := db.SetInventoryExecutionTargetCordonedManually(database, host, false, ""); err != nil {
		t.Fatal(err)
	}
	requireAwaiting(t, awaitingAdmission(t, database, now), host, false, "open at generation 2")
	if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "drain again"); err != nil {
		t.Fatal(err)
	}
	requireAwaiting(t, awaitingAdmission(t, database, now), host, true, "generation 3, never attempted")
}

// Driven by the real delivery: a host whose runner is absent or below
// protocol 7 settles into unknown or not enforced and is read at most once per
// republish interval.
func TestIdleCordonedHostWithoutUsableRunnerIsNotProbedEveryPass(t *testing.T) {
	const host = "idle-no-runner"
	remote := newAdmissionR2Host(t, host)
	database := db.SetupTestDB(t)
	ctx := t.Context()
	t.Cleanup(func() { hostAdmissionClock = time.Now })
	clock := time.Now().Add(time.Minute).Truncate(time.Second)
	hostAdmissionClock = func() time.Time { return clock }

	if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
		t.Fatal(err)
	}
	requireAwaiting(t, awaitingAdmission(t, database, clock), host, true, "before any attempt")

	// No runner state is published: unknown.
	if err := DeliverHostAdmission(ctx, database, host, time.Second); err == nil {
		t.Fatal("absent runner state treated as delivered")
	}
	policy, err := db.GetInventoryHostAdmission(ctx, database, host)
	if err != nil {
		t.Fatal(err)
	}
	if enforcement := db.ClassifyHostAdmissionEnforcement(policy, true); enforcement.State != db.HostAdmissionEnforcementUnknown {
		t.Fatalf("absent runner enforcement = %+v", enforcement)
	}
	for _, offset := range []time.Duration{0, time.Second, time.Minute, hostAdmissionRepublishInterval - time.Second} {
		requireAwaiting(t, awaitingAdmission(t, database, clock.Add(offset)), host, false, "within the limit after unknown")
	}
	requireAwaiting(t, awaitingAdmission(t, database, clock.Add(hostAdmissionRepublishInterval)), host, true, "after the limit")

	// A runner below protocol 7 is not enforced and is not sent anything.
	clock = clock.Add(hostAdmissionRepublishInterval)
	remote.publish(opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersionHostAdmission - 1}, time.Now())
	if err := DeliverHostAdmission(ctx, database, host, time.Second); err == nil {
		t.Fatal("legacy runner accepted an admission policy")
	}
	remote.requireRequests()
	policy, err = db.GetInventoryHostAdmission(ctx, database, host)
	if err != nil {
		t.Fatal(err)
	}
	if enforcement := db.ClassifyHostAdmissionEnforcement(policy, true); enforcement.State != db.HostAdmissionEnforcementNotEnforced {
		t.Fatalf("legacy runner enforcement = %+v", enforcement)
	}
	requireAwaiting(t, awaitingAdmission(t, database, clock.Add(time.Minute)), host, false, "within the limit after not enforced")
	requireAwaiting(t, awaitingAdmission(t, database, clock.Add(hostAdmissionRepublishInterval)), host, true, "after the limit")

	// Positive control: a current runner receives the cordon once selected.
	clock = clock.Add(hostAdmissionRepublishInterval)
	remote.receiver(0, false)
	if err := DeliverHostAdmission(ctx, database, host, time.Second); err != nil {
		t.Fatal(err)
	}
	remote.requireRequests([2]any{int64(1), true})
	requireAwaiting(t, awaitingAdmission(t, database, clock.Add(time.Minute)), host, false, "within the limit after publication")
}
