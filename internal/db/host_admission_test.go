package db

import (
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db/migrations"
)

func requireAdmission(t *testing.T, got *InventoryHostAdmission, generation int64, cordoned bool) {
	t.Helper()
	if got == nil {
		t.Fatalf("admission policy missing, want generation %d cordoned=%t", generation, cordoned)
	}
	if got.Generation != generation || got.Cordoned != cordoned {
		t.Fatalf("admission policy = generation %d cordoned=%t, want generation %d cordoned=%t",
			got.Generation, got.Cordoned, generation, cordoned)
	}
}

func TestNativeCordonIssuesOneGenerationPerRealFlip(t *testing.T) {
	database := SetupTestDB(t)
	ctx := t.Context()
	const host = "host-admission-alpha"

	// An uncordon of a never-cordoned host issues nothing: the receiver's
	// default open admission already matches.
	if err := SetInventoryExecutionTargetCordoned(database, host, false, ""); err != nil {
		t.Fatal(err)
	}
	if got, err := GetInventoryHostAdmission(ctx, database, host); err != nil || got != nil {
		t.Fatalf("open host without a flip has policy %+v (err %v), want none", got, err)
	}

	if err := SetInventoryExecutionTargetCordoned(database, host, true, "operator maintenance"); err != nil {
		t.Fatal(err)
	}
	first, err := GetInventoryHostAdmission(ctx, database, host)
	if err != nil {
		t.Fatal(err)
	}
	requireAdmission(t, first, 1, true)

	// A retry or a reason refresh is not a flip: identical generation, and
	// the newer cordon reason is preserved on the placement row.
	if err := SetInventoryExecutionTargetCordoned(database, host, true, "operator maintenance (extended)"); err != nil {
		t.Fatal(err)
	}
	retried, _ := GetInventoryHostAdmission(ctx, database, host)
	requireAdmission(t, retried, 1, true)
	if retried.ChangedAt != first.ChangedAt {
		t.Fatalf("retry rewrote changed_at %d -> %d", first.ChangedAt, retried.ChangedAt)
	}
	if cordoned, reason, err := IsInventoryExecutionTargetCordoned(ctx, database, host); err != nil || !cordoned || reason != "operator maintenance (extended)" {
		t.Fatalf("placement cordon = %t %q (%v)", cordoned, reason, err)
	}

	// Routine target refresh never manufactures a flip.
	if err := UpsertInventoryExecutionTarget(database, host); err != nil {
		t.Fatal(err)
	}
	if err := SyncExecutionTargets(database); err != nil {
		t.Fatal(err)
	}
	refreshed, _ := GetInventoryHostAdmission(ctx, database, host)
	requireAdmission(t, refreshed, 1, true)

	if err := SetInventoryExecutionTargetCordoned(database, host, false, ""); err != nil {
		t.Fatal(err)
	}
	opened, _ := GetInventoryHostAdmission(ctx, database, host)
	requireAdmission(t, opened, 2, false)
	if err := SetInventoryExecutionTargetCordoned(database, host, false, ""); err != nil {
		t.Fatal(err)
	}
	reopened, _ := GetInventoryHostAdmission(ctx, database, host)
	requireAdmission(t, reopened, 2, false)

	// The generic target setter shares the same persistence path.
	var targetID int64
	if err := database.QueryRow(`SELECT id FROM execution_targets WHERE kind = 'inventory_host' AND host = ?`, host).Scan(&targetID); err != nil {
		t.Fatal(err)
	}
	if err := SetExecutionTargetCordoned(database, targetID, true, "via target id"); err != nil {
		t.Fatal(err)
	}
	viaTarget, _ := GetInventoryHostAdmission(ctx, database, host)
	requireAdmission(t, viaTarget, 3, true)
}

func TestManualUncordonTombstoneAndPolicyCommitTogether(t *testing.T) {
	database := SetupTestDB(t)
	ctx := t.Context()
	const host = "host-admission-schedule"
	if err := SetInventoryCordonScheduleState(ctx, database, host, InventoryCordonScheduleState{
		Start: 100, End: 200, Restore: true, Reason: "scheduled blackout",
	}); err != nil {
		t.Fatal(err)
	}
	if err := SetInventoryExecutionTargetCordoned(database, host, true, "scheduled blackout"); err != nil {
		t.Fatal(err)
	}
	if err := SetInventoryExecutionTargetCordonedManually(database, host, false, ""); err != nil {
		t.Fatal(err)
	}
	state, err := GetInventoryCordonScheduleState(ctx, database, host)
	if err != nil || state == nil || !state.Tombstone || state.Reason != "scheduled blackout" {
		t.Fatalf("schedule ownership after manual uncordon = %+v (%v), want tombstone with reason", state, err)
	}
	policy, _ := GetInventoryHostAdmission(ctx, database, host)
	requireAdmission(t, policy, 2, false)

	// A manual cordon does not tombstone the schedule.
	if err := SetInventoryExecutionTargetCordonedManually(database, host, true, "operator"); err != nil {
		t.Fatal(err)
	}
	policy, _ = GetInventoryHostAdmission(ctx, database, host)
	requireAdmission(t, policy, 3, true)
}

func TestMissingInventoryTargetLeavesNoPolicy(t *testing.T) {
	database := SetupTestDB(t)
	if err := SetExecutionTargetCordoned(database, 987654, true, "absent"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("cordon of absent target = %v, want sql.ErrNoRows", err)
	}
	admissions, err := ListInventoryHostAdmissions(t.Context(), database)
	if err != nil || len(admissions) != 0 {
		t.Fatalf("absent target recorded policies %+v (%v)", admissions, err)
	}
}

func TestAdmissionAcknowledgmentRequiresExactFreshPair(t *testing.T) {
	database := SetupTestDB(t)
	ctx := t.Context()
	const host = "host-admission-ack"
	now := time.Unix(1_800_000_000, 0)
	if err := SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
		t.Fatal(err)
	}
	policy, _ := GetInventoryHostAdmission(ctx, database, host)
	if policy.Delivery() != HostAdmissionDeliveryPending || policy.RemoteDrainAcknowledged() {
		t.Fatalf("fresh policy delivery = %s, want pending", policy.Delivery())
	}

	// Publication is recorded but is not application.
	if ok, err := RecordInventoryHostAdmissionPublished(ctx, database, host, 1, true, now); err != nil || !ok {
		t.Fatalf("record publish = %t, %v", ok, err)
	}
	policy, _ = GetInventoryHostAdmission(ctx, database, host)
	if policy.Delivery() != HostAdmissionDeliveryPublished || policy.RemoteDrainAcknowledged() {
		t.Fatalf("published delivery = %s, want published (not acknowledged)", policy.Delivery())
	}

	for _, wrong := range []struct {
		generation int64
		cordoned   bool
	}{{0, false}, {1, false}, {2, true}} {
		acknowledged, err := RecordInventoryHostAdmissionObservation(ctx, database, host, wrong.generation, wrong.cordoned, now)
		if err != nil || acknowledged {
			t.Fatalf("observation %+v acknowledged=%t err=%v, want not acknowledged", wrong, acknowledged, err)
		}
	}
	acknowledged, err := RecordInventoryHostAdmissionObservation(ctx, database, host, 1, true, now)
	if err != nil || !acknowledged {
		t.Fatalf("exact observation acknowledged=%t err=%v", acknowledged, err)
	}
	policy, _ = GetInventoryHostAdmission(ctx, database, host)
	if !policy.RemoteDrainAcknowledged() || policy.AcknowledgedAt == nil || *policy.AcknowledgedAt != now.Unix() {
		t.Fatalf("exact acknowledgment not recorded: %+v", policy)
	}

	// A later re-observation keeps the original acknowledgment time.
	if _, err := RecordInventoryHostAdmissionObservation(ctx, database, host, 1, true, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	policy, _ = GetInventoryHostAdmission(ctx, database, host)
	if policy.AcknowledgedAt == nil || *policy.AcknowledgedAt != now.Unix() {
		t.Fatalf("re-observation moved acknowledged_at: %+v", policy)
	}

	// An unreadable receiver neither proves nor erases the evidence.
	if err := RecordInventoryHostAdmissionUnobserved(ctx, database, host, HostAdmissionObservationUnknown, "state stale", now); err != nil {
		t.Fatal(err)
	}
	policy, _ = GetInventoryHostAdmission(ctx, database, host)
	if policy.Delivery() != HostAdmissionDeliveryAcknowledged || policy.Observation != HostAdmissionObservationUnknown || policy.ObservationDetail != "state stale" {
		t.Fatalf("unknown read changed evidence: %+v", policy)
	}

	// A fresh observation that lost the policy withdraws the acknowledgment.
	if _, err := RecordInventoryHostAdmissionObservation(ctx, database, host, 0, false, now); err != nil {
		t.Fatal(err)
	}
	policy, _ = GetInventoryHostAdmission(ctx, database, host)
	if policy.RemoteDrainAcknowledged() || policy.AcknowledgedGeneration != 0 || policy.AcknowledgedAt != nil {
		t.Fatalf("contradicted acknowledgment survived: %+v", policy)
	}
	if _, err := RecordInventoryHostAdmissionObservation(ctx, database, host, 1, true, now); err != nil {
		t.Fatal(err)
	}

	// A flip makes the old acknowledgment stale for the new generation, and
	// a late observation of the old pair cannot acknowledge the new one.
	if err := SetInventoryExecutionTargetCordoned(database, host, false, ""); err != nil {
		t.Fatal(err)
	}
	policy, _ = GetInventoryHostAdmission(ctx, database, host)
	requireAdmission(t, policy, 2, false)
	if policy.Delivery() == HostAdmissionDeliveryAcknowledged {
		t.Fatal("previous generation's acknowledgment acknowledged the flip")
	}
	if acknowledged, _ := RecordInventoryHostAdmissionObservation(ctx, database, host, 1, true, now); acknowledged {
		t.Fatal("stale generation acknowledged the newer policy")
	}
	if ok, _ := RecordInventoryHostAdmissionPublished(ctx, database, host, 1, true, now); ok {
		t.Fatal("publication of a superseded policy was recorded against the current one")
	}

	// A legacy receiver is a fresh observation that nothing is enforced.
	if _, err := RecordInventoryHostAdmissionObservation(ctx, database, host, 2, false, now); err != nil {
		t.Fatal(err)
	}
	if err := RecordInventoryHostAdmissionUnobserved(ctx, database, host, HostAdmissionObservationUnsupported, "protocol 6", now); err != nil {
		t.Fatal(err)
	}
	policy, _ = GetInventoryHostAdmission(ctx, database, host)
	if policy.Delivery() != HostAdmissionDeliveryUnsupported || policy.AcknowledgedGeneration != 0 {
		t.Fatalf("legacy receiver kept acknowledgment: %+v", policy)
	}
}

func TestAdmissionGenerationAdvancesPastReceiverWithoutFlippingPolicy(t *testing.T) {
	database := SetupTestDB(t)
	ctx := t.Context()
	const host = "host-admission-restored"
	now := time.Unix(1_800_000_000, 0)
	if err := SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
		t.Fatal(err)
	}
	// The receiver holds generation 7 from before a ledger restore.
	if _, err := RecordInventoryHostAdmissionObservation(ctx, database, host, 7, false, now); err != nil {
		t.Fatal(err)
	}
	advanced, changed, err := AdvanceInventoryHostAdmissionPastReceiver(ctx, database, host, 1, true, 7, now)
	if err != nil || !changed {
		t.Fatalf("advance = %+v changed=%t err=%v", advanced, changed, err)
	}
	requireAdmission(t, advanced, 8, true)
	// A second advance from the stale expectation is refused.
	again, changed, err := AdvanceInventoryHostAdmissionPastReceiver(ctx, database, host, 1, true, 7, now)
	if err != nil || changed {
		t.Fatalf("stale advance changed=%t err=%v", changed, err)
	}
	requireAdmission(t, again, 8, true)
	// The next real flip also clears every generation the receiver reported.
	if _, err := RecordInventoryHostAdmissionObservation(ctx, database, host, 11, true, now); err != nil {
		t.Fatal(err)
	}
	if err := SetInventoryExecutionTargetCordoned(database, host, false, ""); err != nil {
		t.Fatal(err)
	}
	flipped, _ := GetInventoryHostAdmission(ctx, database, host)
	requireAdmission(t, flipped, 12, false)
}

// Concurrent native writers must never publish one call's policy with
// another call's generation: every generation names exactly one policy, the
// generation never decreases, and the final policy matches the placement flag.
func TestConcurrentCordonWritersKeepGenerationPolicyPairing(t *testing.T) {
	database := SetupTestDB(t)
	UseWALWriterForTest(t, database)
	ctx := t.Context()
	const host = "host-admission-race"
	if err := SetInventoryExecutionTargetCordoned(database, host, true, "start"); err != nil {
		t.Fatal(err)
	}
	const writers, rounds = 4, 25
	var wg sync.WaitGroup
	writerErrs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				cordoned := (w+i)%2 == 0
				if err := SetInventoryExecutionTargetCordoned(database, host, cordoned, fmt.Sprintf("writer %d", w)); err != nil {
					writerErrs <- err
					return
				}
			}
		}(w)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	seen := map[int64]bool{}
	var last int64
	observe := func() error {
		policy, err := GetInventoryHostAdmission(ctx, database, host)
		if err != nil {
			return err
		}
		if policy.Generation < last {
			return fmt.Errorf("generation decreased %d -> %d", last, policy.Generation)
		}
		last = policy.Generation
		if prior, ok := seen[policy.Generation]; ok && prior != policy.Cordoned {
			return fmt.Errorf("generation %d named both cordoned=%t and cordoned=%t", policy.Generation, prior, policy.Cordoned)
		}
		seen[policy.Generation] = policy.Cordoned
		// Odd generations are cordons and even ones uncordons, because the
		// policy started cordoned at 1 and only real flips advance it.
		if (policy.Generation%2 == 1) != policy.Cordoned {
			return fmt.Errorf("generation %d paired with cordoned=%t", policy.Generation, policy.Cordoned)
		}
		return nil
	}
	var observeErr error
	for running := true; running && observeErr == nil; {
		select {
		case <-done:
			running = false
		default:
		}
		observeErr = observe()
	}
	<-done
	if observeErr == nil {
		observeErr = observe()
	}
	close(writerErrs)
	for err := range writerErrs {
		t.Fatalf("concurrent cordon writer: %v", err)
	}
	if observeErr != nil {
		t.Fatal(observeErr)
	}
	cordoned, _, err := IsInventoryExecutionTargetCordoned(ctx, database, host)
	if err != nil {
		t.Fatal(err)
	}
	final, _ := GetInventoryHostAdmission(ctx, database, host)
	if final.Cordoned != cordoned {
		t.Fatalf("final policy cordoned=%t but placement cordoned=%t", final.Cordoned, cordoned)
	}
}

func TestMigrationIssuesGenerationOneToExistingInventoryCordons(t *testing.T) {
	database := SetupTestDB(t)
	ctx := t.Context()
	if err := migrations.DownTo(ctx, database, 110); err != nil {
		t.Fatalf("down to 110: %v", err)
	}
	for _, row := range []struct {
		host     string
		cordoned int
	}{{"legacy-cordoned", 1}, {"legacy-open", 0}} {
		if _, err := database.Exec(`
			INSERT INTO execution_targets (kind, host, status, cordoned, cordon_reason, cordoned_at, created_at, updated_at)
			VALUES ('inventory_host', ?, 'ready', ?, 'pre-migration', 500, 400, 600)`, row.host, row.cordoned); err != nil {
			t.Fatal(err)
		}
	}
	if err := migrations.Up(ctx, database); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	migrated, err := GetInventoryHostAdmission(ctx, database, "legacy-cordoned")
	if err != nil {
		t.Fatal(err)
	}
	requireAdmission(t, migrated, 1, true)
	if migrated.ChangedAt != 500 || migrated.Delivery() != HostAdmissionDeliveryPending {
		t.Fatalf("migrated cordon = %+v, want changed_at 500 and pending delivery", migrated)
	}
	if open, err := GetInventoryHostAdmission(ctx, database, "legacy-open"); err != nil || open != nil {
		t.Fatalf("open host received a migrated policy %+v (%v)", open, err)
	}
	// The first real flip after migration continues the generation.
	if err := SetInventoryExecutionTargetCordoned(database, "legacy-cordoned", false, ""); err != nil {
		t.Fatal(err)
	}
	flipped, _ := GetInventoryHostAdmission(ctx, database, "legacy-cordoned")
	requireAdmission(t, flipped, 2, false)
}
