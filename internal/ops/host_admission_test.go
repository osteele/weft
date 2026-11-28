package ops

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
)

// admissionR2Host routes host through a fake R2 inventory store (the only
// external transport replaced here) and refuses any SSH fallback.
type admissionR2Host struct {
	t        *testing.T
	host     string
	store    *fakeInventoryQueueStore
	stateKey string
}

func newAdmissionR2Host(t *testing.T, host string) *admissionR2Host {
	t.Helper()
	originalConfig, originalStore, originalSSH := loadQueueConfig, newInventoryQueueStore, appendQueueCommandSSH
	t.Cleanup(func() {
		loadQueueConfig, newInventoryQueueStore, appendQueueCommandSSH = originalConfig, originalStore, originalSSH
	})
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{host: {QueueTransport: queueTransportR2Pull}}}, nil
	}
	store := &fakeInventoryQueueStore{objects: map[string][]byte{}}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	appendQueueCommandSSH = func(string, opsqueue.QueueCommand, opsqueue.AppendCommandOptions) error {
		t.Error("an R2 inventory host received an SSH admission command")
		return errors.New("unexpected SSH append")
	}
	mockSSHFunc(t, func(string, string) (string, string, int) {
		return "", "R2-pull admission delivery must not use SSH", 1
	})
	stateKey, err := inventoryqueue.StateKey(host)
	if err != nil {
		t.Fatal(err)
	}
	return &admissionR2Host{t: t, host: host, store: store, stateKey: stateKey}
}

func (h *admissionR2Host) publish(state opsqueue.RunnerState, updatedAt time.Time) {
	h.t.Helper()
	encoded, err := json.Marshal(inventoryqueue.State{
		Version: inventoryqueue.Version, Host: h.host, UpdatedAt: updatedAt,
		AgentVersion: "admission-receiver", Runner: state,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	h.store.objects[h.stateKey] = encoded
}

func (h *admissionR2Host) receiver(generation int64, cordoned bool) {
	h.t.Helper()
	h.publish(opsqueue.RunnerState{
		QueueProtocolVersion: opsqueue.QueueProtocolVersionHostAdmission,
		AdmissionGeneration:  generation, AdmissionCordoned: cordoned,
	}, time.Now())
}

// requests returns every queue command published to the host's inbox.
func (h *admissionR2Host) requests() []opsqueue.QueueCommand {
	h.t.Helper()
	var commands []opsqueue.QueueCommand
	for key, data := range h.store.objects {
		if key == h.stateKey {
			continue
		}
		var request inventoryqueue.Request
		if err := json.Unmarshal(data, &request); err != nil {
			h.t.Fatal(err)
		}
		if request.Host != h.host {
			h.t.Fatalf("request addressed to %q", request.Host)
		}
		commands = append(commands, request.Command)
	}
	return commands
}

func (h *admissionR2Host) requireRequests(want ...[2]any) {
	h.t.Helper()
	got := h.requests()
	if len(got) != len(want) {
		h.t.Fatalf("published %d admission requests %+v, want %d", len(got), got, len(want))
	}
	remaining := append([]opsqueue.QueueCommand(nil), got...)
	for _, w := range want {
		found := false
		for i, command := range remaining {
			if command.Op == opsqueue.OpHostAdmission &&
				command.ProtocolVersion == opsqueue.QueueProtocolVersionHostAdmission &&
				command.AdmissionGeneration == w[0].(int64) && command.AdmissionCordoned == w[1].(bool) &&
				command.JobID == 0 && command.RunID == 0 && command.Job == nil {
				remaining = append(remaining[:i], remaining[i+1:]...)
				found = true
				break
			}
		}
		if !found {
			h.t.Fatalf("missing admission request generation %v cordoned %v in %+v", w[0], w[1], got)
		}
	}
}

func requireDelivery(t *testing.T, policy *db.InventoryHostAdmission, generation int64, cordoned bool, delivery db.HostAdmissionDelivery) {
	t.Helper()
	if policy == nil || policy.Generation != generation || policy.Cordoned != cordoned || policy.Delivery() != delivery {
		t.Fatalf("admission policy = %+v, want generation %d cordoned=%t delivery %s", policy, generation, cordoned, delivery)
	}
}

func TestHostAdmissionDeliveryRequiresFreshExactReceiverAcknowledgment(t *testing.T) {
	const host = "host-admission-r2"
	remote := newAdmissionR2Host(t, host)
	database := db.SetupTestDB(t)
	ctx := t.Context()
	current := func() *db.InventoryHostAdmission {
		t.Helper()
		policy, err := db.GetInventoryHostAdmission(ctx, database, host)
		if err != nil {
			t.Fatal(err)
		}
		return policy
	}
	deliver := func() error { return DeliverHostAdmission(ctx, database, host, time.Second) }

	// A host with no recorded policy needs no delivery and no observation.
	if err := deliver(); err != nil {
		t.Fatalf("no policy: %v", err)
	}
	if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "drain before maintenance"); err != nil {
		t.Fatal(err)
	}

	// Absent runner state is unknown, never drained, and publishes nothing.
	if err := deliver(); err == nil {
		t.Fatal("absent receiver state treated as delivered")
	}
	requireDelivery(t, current(), 1, true, db.HostAdmissionDeliveryUnknown)
	remote.requireRequests()

	// A legacy receiver gets no command: it would hold its cursor on it.
	remote.publish(opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersionHostAdmission - 1}, time.Now())
	if err := deliver(); err == nil {
		t.Fatal("legacy receiver accepted an admission policy")
	}
	requireDelivery(t, current(), 1, true, db.HostAdmissionDeliveryUnsupported)
	remote.requireRequests()

	// A transport failure leaves the policy pending.
	remote.receiver(0, false)
	remote.store.putError = errors.New("injected R2 publish failure")
	if err := deliver(); err == nil {
		t.Fatal("transport failure swallowed")
	}
	remote.store.putError = nil
	requireDelivery(t, current(), 1, true, db.HostAdmissionDeliveryPending)
	remote.requireRequests()

	// A successful append is publication, not application.
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	requireDelivery(t, current(), 1, true, db.HostAdmissionDeliveryPublished)
	if current().RemoteDrainAcknowledged() {
		t.Fatal("append success was recorded as a remote drain")
	}
	remote.requireRequests([2]any{int64(1), true})

	// An unapplied publication is not re-sent on every pass...
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	remote.requireRequests([2]any{int64(1), true})
	// ...but the identical generation is re-sent after the interval.
	t.Cleanup(func() { hostAdmissionClock = time.Now })
	hostAdmissionClock = func() time.Time { return time.Now().Add(hostAdmissionRepublishInterval + time.Minute) }
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	hostAdmissionClock = time.Now
	remote.requireRequests([2]any{int64(1), true}, [2]any{int64(1), true})

	// Fresh exact receiver state acknowledges without another command.
	remote.receiver(1, true)
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	requireDelivery(t, current(), 1, true, db.HostAdmissionDeliveryAcknowledged)
	if !current().RemoteDrainAcknowledged() {
		t.Fatal("exact fresh receiver state did not acknowledge the drain")
	}
	remote.requireRequests([2]any{int64(1), true}, [2]any{int64(1), true})

	// Stale or malformed receiver state is unknown: it neither proves nor
	// erases the acknowledgment, and nothing is published.
	remote.publish(opsqueue.RunnerState{
		QueueProtocolVersion: opsqueue.QueueProtocolVersionHostAdmission,
		AdmissionGeneration:  1, AdmissionCordoned: true,
	}, time.Now().Add(-10*time.Minute))
	if err := deliver(); err == nil {
		t.Fatal("stale receiver state was accepted")
	}
	stale := current()
	if stale.Observation != db.HostAdmissionObservationUnknown || stale.Delivery() != db.HostAdmissionDeliveryAcknowledged {
		t.Fatalf("stale observation = %+v", stale)
	}
	remote.receiver(0, true)
	if err := deliver(); err == nil {
		t.Fatal("malformed receiver state was accepted")
	}
	if current().Observation != db.HostAdmissionObservationUnknown {
		t.Fatalf("malformed observation = %+v", current())
	}
	remote.requireRequests([2]any{int64(1), true}, [2]any{int64(1), true})

	// A fresh receiver that lost its policy withdraws the acknowledgment and
	// receives the identical generation again.
	remote.receiver(0, false)
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	if current().RemoteDrainAcknowledged() {
		t.Fatal("receiver without the cordon still counted as draining")
	}
	remote.requireRequests([2]any{int64(1), true}, [2]any{int64(1), true}, [2]any{int64(1), true})
	remote.receiver(1, true)
	if err := deliver(); err != nil {
		t.Fatal(err)
	}

	// A real flip gets a new generation; the old acknowledgment does not
	// carry over, and an uncordon is delivered through the same path.
	if err := db.SetInventoryExecutionTargetCordonedManually(database, host, false, ""); err != nil {
		t.Fatal(err)
	}
	requireDelivery(t, current(), 2, false, db.HostAdmissionDeliveryPending)
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	requireDelivery(t, current(), 2, false, db.HostAdmissionDeliveryPublished)
	remote.requireRequests([2]any{int64(1), true}, [2]any{int64(1), true}, [2]any{int64(1), true}, [2]any{int64(2), false})
	remote.receiver(2, false)
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	requireDelivery(t, current(), 2, false, db.HostAdmissionDeliveryAcknowledged)

	// An acknowledged open policy needs no further receiver reads.
	delete(remote.store.objects, remote.stateKey)
	if err := deliver(); err != nil {
		t.Fatalf("acknowledged open policy re-observed the receiver: %v", err)
	}
}

// A receiver holding a generation this ledger never issued for the current
// policy (a restored controller database) would discard every delivery as
// stale. The unchanged policy is re-issued above it.
func TestHostAdmissionDeliveryReissuesPolicyAboveReceiverGeneration(t *testing.T) {
	const host = "host-admission-restored"
	remote := newAdmissionR2Host(t, host)
	database := db.SetupTestDB(t)
	ctx := t.Context()
	if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
		t.Fatal(err)
	}
	remote.receiver(6, false)
	if err := DeliverHostAdmission(ctx, database, host, time.Second); err != nil {
		t.Fatal(err)
	}
	policy, err := db.GetInventoryHostAdmission(ctx, database, host)
	if err != nil {
		t.Fatal(err)
	}
	requireDelivery(t, policy, 7, true, db.HostAdmissionDeliveryPublished)
	remote.requireRequests([2]any{int64(7), true})
}

// Host sync delivers a cordoned host's policy before any queued dispatch,
// for any cordon writer: here the native setter the schedule evaluator uses.
func TestSyncHostDeliversCordonToCordonedHost(t *testing.T) {
	const host = "host-admission-sync"
	remote := newAdmissionR2Host(t, host)
	database := db.SetupTestDB(t)
	if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "scheduled blackout (Wed 09:00-16:00 UTC)"); err != nil {
		t.Fatal(err)
	}
	remote.receiver(0, false)
	if _, err := SyncHost(database, host, HostSyncOptions{
		Context: t.Context(), Mode: SyncModeFull, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
	}, nil); err != nil {
		t.Fatal(err)
	}
	remote.requireRequests([2]any{int64(1), true})
	policy, err := db.GetInventoryHostAdmission(t.Context(), database, host)
	if err != nil {
		t.Fatal(err)
	}
	requireDelivery(t, policy, 1, true, db.HostAdmissionDeliveryPublished)

	remote.receiver(1, true)
	if _, err := SyncHost(database, host, HostSyncOptions{
		Context: t.Context(), Mode: SyncModeStatus, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
	}, nil); err != nil {
		t.Fatal(err)
	}
	policy, _ = db.GetInventoryHostAdmission(t.Context(), database, host)
	if !policy.RemoteDrainAcknowledged() {
		t.Fatalf("host sync did not record the exact acknowledgment: %+v", policy)
	}
	remote.requireRequests([2]any{int64(1), true})
}
