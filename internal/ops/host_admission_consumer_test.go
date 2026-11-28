package ops_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
	"github.com/osteele/weft/internal/ssh"
)

// sshInventoryReceiver stands in for one SSH-transport inventory host. The
// only replaced boundary is the SSH command runner: appends land in a real
// command log, the real queue-runner command processor applies them, and
// state reads return the runner's own persisted state file.
type sshInventoryReceiver struct {
	t           *testing.T
	host        string
	queueDir    string
	mu          sync.Mutex
	appended    []opsqueue.QueueCommand
	unreachable bool
}

func newSSHInventoryReceiver(t *testing.T, host string, protocol int) *sshInventoryReceiver {
	t.Helper()
	receiver := &sshInventoryReceiver{t: t, host: host, queueDir: t.TempDir()}
	state := runner.NewState()
	state.SetAgentIdentity("admission-consumer", protocol)
	// An attempt that is already running and one that is queued: the cordon
	// must leave both exactly as they are.
	state.Running["41"] = runner.RunningJobState{RunID: 7, StartedAt: 1_700_000_000}
	state.AddPending(42)
	if err := state.Save(receiver.statePath()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ssh.SetRunner(receiver.run))
	return receiver
}

func (r *sshInventoryReceiver) statePath() string {
	return filepath.Join(r.queueDir, opsqueue.StateFileName())
}

func (r *sshInventoryReceiver) commandsPath() string {
	return filepath.Join(r.queueDir, opsqueue.CommandsFileName())
}

func (r *sshInventoryReceiver) run(host, command string) (string, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if host != r.host {
		return "", "unexpected host " + host, errors.New("exit status 255")
	}
	if r.unreachable {
		return "", "ssh: connect to host " + host + " port 22: Connection refused", errors.New("exit status 255")
	}
	if command == "cat "+opsqueue.StateFilePath() {
		data, err := os.ReadFile(r.statePath())
		if err != nil {
			return "", err.Error(), errors.New("exit status 1")
		}
		return string(data), "", nil
	}
	const printfPrefix = `printf '%s\n' '`
	suffix := `' >> ` + opsqueue.CommandsFilePath()
	start := strings.Index(command, printfPrefix)
	if start >= 0 && strings.HasSuffix(command, suffix) {
		line := command[start+len(printfPrefix) : len(command)-len(suffix)]
		line = strings.ReplaceAll(line, `'\''`, `'`)
		var queued opsqueue.QueueCommand
		if err := json.Unmarshal([]byte(line), &queued); err != nil {
			return "", err.Error(), errors.New("exit status 1")
		}
		if err := opsqueue.AppendCommandLocal(r.commandsPath(), queued); err != nil {
			return "", err.Error(), errors.New("exit status 1")
		}
		r.appended = append(r.appended, queued)
		return "", "", nil
	}
	return "", "unexpected command: " + command, errors.New("exit status 127")
}

// applyQueuedCommands is one receiver tick: load the persisted state (as a
// restarted runner would) and process the command log from its cursor.
func (r *sshInventoryReceiver) applyQueuedCommands() *runner.State {
	r.t.Helper()
	state, err := runner.LoadState(r.statePath())
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := runner.NewCommandProcessor(r.commandsPath(), r.queueDir, r.queueDir).ProcessCommands(state); err != nil {
		r.t.Fatal(err)
	}
	// The live runner republishes its state every tick.
	if err := state.Save(r.statePath()); err != nil {
		r.t.Fatal(err)
	}
	return state
}

func (r *sshInventoryReceiver) appendedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.appended)
}

func (r *sshInventoryReceiver) lastAppended() opsqueue.QueueCommand {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.appended) == 0 {
		r.t.Fatal("no command appended")
	}
	return r.appended[len(r.appended)-1]
}

func TestCordonControllerDeliversToRealReceiverAndObservesExactAcknowledgment(t *testing.T) {
	const host = "inventory-admission-consumer"
	database := db.SetupTestDB(t)
	ctx := t.Context()
	receiver := newSSHInventoryReceiver(t, host, opsqueue.QueueProtocolVersion)
	policy := func() *db.InventoryHostAdmission {
		t.Helper()
		current, err := db.GetInventoryHostAdmission(ctx, database, host)
		if err != nil || current == nil {
			t.Fatalf("admission policy = %+v, %v", current, err)
		}
		return current
	}
	deliver := func() error { return ops.DeliverHostAdmission(ctx, database, host, time.Second) }

	// Operator cordon: database placement eligibility changes at once, the
	// remote drain only once the receiver acknowledges it.
	if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "drain for maintenance"); err != nil {
		t.Fatal(err)
	}
	if cordoned, _, err := db.IsInventoryExecutionTargetCordoned(ctx, database, host); err != nil || !cordoned {
		t.Fatalf("placement cordon = %t, %v", cordoned, err)
	}
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	emitted := receiver.lastAppended()
	if emitted.Op != opsqueue.OpHostAdmission || emitted.AdmissionGeneration != 1 || !emitted.AdmissionCordoned ||
		emitted.ProtocolVersion != opsqueue.QueueProtocolVersionHostAdmission {
		t.Fatalf("emitted command = %+v, want host_admission generation 1 cordoned", emitted)
	}
	if p := policy(); p.Delivery() != db.HostAdmissionDeliveryPublished || p.RemoteDrainAcknowledged() {
		t.Fatalf("appended policy reported as %s before the receiver applied it", p.Delivery())
	}

	// The receiver applies it with its cursor; running and queued work are
	// untouched, and the next observation is the acknowledgment.
	applied := receiver.applyQueuedCommands()
	if !applied.AdmissionCordonedValue() || applied.AdmissionGeneration != 1 {
		t.Fatalf("receiver policy = generation %d cordoned=%t", applied.AdmissionGeneration, applied.AdmissionCordoned)
	}
	if applied.Running["41"].RunID != 7 || !applied.IsPending(42) {
		t.Fatalf("cordon changed running/queued work: running=%+v pending=%v", applied.Running, applied.Pending)
	}
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	if !policy().RemoteDrainAcknowledged() {
		t.Fatalf("exact receiver state not acknowledged: %+v", policy())
	}
	if receiver.appendedCount() != 1 {
		t.Fatalf("acknowledged policy was re-sent: %d appends", receiver.appendedCount())
	}

	// Restart and replay: the receiver reloads its policy with its cursor,
	// and a re-sent identical generation changes nothing.
	if err := opsqueue.AppendCommandLocal(receiver.commandsPath(), opsqueue.NewHostAdmissionCommand(1, true)); err != nil {
		t.Fatal(err)
	}
	replayed := receiver.applyQueuedCommands()
	if !replayed.AdmissionCordoned || replayed.AdmissionGeneration != 1 {
		t.Fatal("replayed generation changed the receiver policy")
	}

	// Transport failure is unknown, never a new acknowledgment or a drain
	// proof for a later generation.
	receiver.mu.Lock()
	receiver.unreachable = true
	receiver.mu.Unlock()
	if err := deliver(); err == nil {
		t.Fatal("unreachable receiver reported as delivered")
	}
	if p := policy(); p.Observation != db.HostAdmissionObservationUnknown {
		t.Fatalf("unreachable observation = %+v", p)
	}
	receiver.mu.Lock()
	receiver.unreachable = false
	receiver.mu.Unlock()

	// Uncordon: a new generation lifts only the admission gate.
	if err := db.SetInventoryExecutionTargetCordonedManually(database, host, false, ""); err != nil {
		t.Fatal(err)
	}
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	if emitted := receiver.lastAppended(); emitted.AdmissionGeneration != 2 || emitted.AdmissionCordoned {
		t.Fatalf("uncordon emitted %+v", emitted)
	}
	// A delayed copy of the old cordon arrives after the uncordon.
	if err := opsqueue.AppendCommandLocal(receiver.commandsPath(), opsqueue.NewHostAdmissionCommand(1, true)); err != nil {
		t.Fatal(err)
	}
	opened := receiver.applyQueuedCommands()
	if opened.AdmissionCordoned || opened.AdmissionGeneration != 2 {
		t.Fatalf("stale cordon overrode uncordon: generation %d cordoned=%t", opened.AdmissionGeneration, opened.AdmissionCordoned)
	}
	if opened.Running["41"].RunID != 7 || !opened.IsPending(42) {
		t.Fatal("uncordon changed running or queued work")
	}
	if err := deliver(); err != nil {
		t.Fatal(err)
	}
	if p := policy(); p.Delivery() != db.HostAdmissionDeliveryAcknowledged || p.Generation != 2 || p.Cordoned {
		t.Fatalf("uncordon acknowledgment = %+v", p)
	}
}

func TestCordonControllerRefusesLegacyReceiver(t *testing.T) {
	const host = "inventory-admission-legacy"
	database := db.SetupTestDB(t)
	ctx := t.Context()
	receiver := newSSHInventoryReceiver(t, host, opsqueue.QueueProtocolVersionHostAdmission-1)
	if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
		t.Fatal(err)
	}
	err := ops.DeliverHostAdmission(ctx, database, host, time.Second)
	if err == nil || !strings.Contains(err.Error(), fmt.Sprint(opsqueue.QueueProtocolVersionHostAdmission)) {
		t.Fatalf("legacy receiver delivery error = %v", err)
	}
	if receiver.appendedCount() != 0 {
		t.Fatal("a command the legacy receiver cannot interpret was appended")
	}
	policy, err := db.GetInventoryHostAdmission(ctx, database, host)
	if err != nil || policy == nil || policy.Delivery() != db.HostAdmissionDeliveryUnsupported || policy.RemoteDrainAcknowledged() {
		t.Fatalf("legacy receiver policy = %+v, %v; want unsupported, not drained", policy, err)
	}
}
