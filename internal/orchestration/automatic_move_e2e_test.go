package orchestration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
)

// moveE2ELog is the order in which the two hosts were touched.
type moveE2ELog struct {
	mu     sync.Mutex
	events []string
}

func (l *moveE2ELog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *moveE2ELog) index(event string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, e := range l.events {
		if e == event {
			return i
		}
	}
	return -1
}

func (l *moveE2ELog) tail(n int) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.events) <= n {
		return append([]string(nil), l.events...)
	}
	return append([]string(nil), l.events[len(l.events)-n:]...)
}

// moveE2EReceiver stands in for one SSH-transport inventory host: a real home
// directory in which every command Weft sends over SSH is executed by a real
// shell, and in which the real queue-runner command processor applies the
// command log. The replaced boundaries are the SSH connection itself and the
// rsync that ships a job's source tree. Nothing here models what a runner does
// with a queue command or what a host command prints.
type moveE2EReceiver struct {
	t        *testing.T
	host     string
	home     string
	queueDir string
	log      *moveE2ELog
	mu       sync.Mutex
}

func newMoveE2EReceiver(t *testing.T, host string, log *moveE2ELog) *moveE2EReceiver {
	t.Helper()
	home := t.TempDir()
	r := &moveE2EReceiver{t: t, host: host, home: home, queueDir: filepath.Join(home, ".cache", "weft", "queue"), log: log}
	if err := os.MkdirAll(r.queueDir, 0o755); err != nil {
		t.Fatal(err)
	}
	state := runner.NewState()
	state.SetAgentIdentity("move-e2e", opsqueue.QueueProtocolVersion)
	if err := state.Save(r.statePath()); err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *moveE2EReceiver) statePath() string {
	return filepath.Join(r.queueDir, opsqueue.StateFileName())
}

func (r *moveE2EReceiver) commandsPath() string {
	return filepath.Join(r.queueDir, opsqueue.CommandsFileName())
}

// handle executes one SSH command in this host's home directory.
func (r *moveE2EReceiver) handle(command string) (string, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	short := command
	if len(short) > 120 {
		short = short[:120] + "..."
	}
	r.log.add(r.host + " $ " + short)
	cmd := exec.Command("sh", "-c", command)
	cmd.Dir = r.home
	cmd.Env = append(os.Environ(), "HOME="+r.home)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return stdout.String(), stderr.String(), fmt.Errorf("exit status %d", exit.ExitCode())
		}
		return stdout.String(), stderr.String(), err
	}
	return stdout.String(), stderr.String(), nil
}

// seed appends commands to the receiver's log the way a controller earlier in
// its life would have, then applies them.
func (r *moveE2EReceiver) seed(commands ...opsqueue.QueueCommand) {
	r.t.Helper()
	for _, command := range commands {
		if err := opsqueue.AppendCommandLocal(r.commandsPath(), command); err != nil {
			r.t.Fatal(err)
		}
	}
	r.tick()
}

// tick is one receiver cycle: load the persisted state (as a restarted runner
// would), process the command log from its cursor with the real processor, and
// republish state.
func (r *moveE2EReceiver) tick() *runner.State {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	state, err := runner.LoadState(r.statePath())
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := runner.NewCommandProcessor(r.commandsPath(), r.queueDir, r.queueDir).ProcessCommands(state); err != nil {
		r.t.Fatal(err)
	}
	if err := state.Save(r.statePath()); err != nil {
		r.t.Fatal(err)
	}
	return state
}

func (r *moveE2EReceiver) load() *runner.State {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	state, err := runner.LoadState(r.statePath())
	if err != nil {
		r.t.Fatal(err)
	}
	return state
}

// commands lists every command in this host's log, in order.
func (r *moveE2EReceiver) commands() []opsqueue.QueueCommand {
	r.mu.Lock()
	defer r.mu.Unlock()
	file, err := os.Open(r.commandsPath())
	if err != nil {
		return nil
	}
	defer file.Close()
	var all []opsqueue.QueueCommand
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 1<<20), 16<<20)
	for scanner.Scan() {
		var queued opsqueue.QueueCommand
		if err := json.Unmarshal(scanner.Bytes(), &queued); err == nil {
			all = append(all, queued)
		}
	}
	return all
}

// commandOps lists the op of every command in this host's log, in order.
func (r *moveE2EReceiver) commandOps() []string {
	var names []string
	for _, c := range r.commands() {
		names = append(names, c.Op)
	}
	return names
}

func (r *moveE2EReceiver) count(op string) int {
	n := 0
	for _, name := range r.commandOps() {
		if name == op {
			n++
		}
	}
	return n
}

// installMoveE2EReceivers routes the SSH boundary to the receivers and the
// source-tree rsync to a recorder.
func installMoveE2EReceivers(t *testing.T, log *moveE2ELog, receivers ...*moveE2EReceiver) {
	t.Helper()
	t.Cleanup(ssh.SetRunner(func(host, command string) (string, string, error) {
		for _, r := range receivers {
			if r.host == host {
				return r.handle(command)
			}
		}
		return "", "unexpected host " + host, errors.New("exit status 255")
	}))
	t.Cleanup(srcsync.SetSyncFunc(func(host, _, _ string, _ []string) error {
		log.add("sync:" + host)
		return nil
	}))
}

// realMoveDeps wires the controller to the production receiver adapters over
// the SSH boundary, in place of the hand-written fakes: the held target add,
// the retirement, the release and every observation go through the real ops
// publishers and interpreters, and the real queue-runner command processor
// answers them.
func realMoveDeps(f *automaticMoveFixture) AutomaticMoveDeps {
	deps := f.deps()
	deps.RequireMoveTargetHoldProtocol = ops.RequireMoveTargetHoldProtocol
	deps.ObserveMoveTargetAdmission = ops.ObserveMoveTargetAdmission
	deps.ReleaseMoveTarget = ops.ReleaseMoveTarget
	deps.RetireQueuedMoveSource = ops.RetireQueuedMoveSource
	deps.ObserveMoveSourceRetirement = ops.ObserveMoveSourceRetirement
	deps.ObserveSourceCustody = ops.ObserveMoveTargetAdmission
	deps.PublishHeldMoveTarget = ops.QueueHeldMoveTargetToRemote
	deps.CancelMoveTarget = ops.CancelAutomaticMoveTarget
	deps.RefreshSourceAdmission = ops.DeliverHostAdmission
	return deps
}

// syncBothHosts runs the real host sync on the source and the destination, as
// the daemon would between controller passes.
func syncBothHosts(t *testing.T, f *automaticMoveFixture) {
	t.Helper()
	for _, host := range []string{autoMoveSource, autoMoveTarget} {
		if _, err := ops.SyncHost(f.database, host, ops.HostSyncOptions{
			Context: context.Background(), Mode: ops.SyncModeFull, SkipSamples: true, Timeout: time.Second,
		}, nil); err != nil {
			t.Fatalf("SyncHost(%s): %v", host, err)
		}
	}
}

// A queued, pool-bound job on a cordoned source is handed to its destination
// end to end: the controller publishes through the real adapters, the real
// queue-runner command processor on each host answers, and the real host sync
// runs on both hosts between passes. The destination holds the add until the
// source is retired, authority moves only on the receipts, the destination is
// then released, and the job is queued exactly once, on the destination.
func TestAutomaticMoveHandsOffThroughRealReceiversAndHostSync(t *testing.T) {
	f := newAutomaticMoveFixture(t)
	log := &moveE2ELog{}
	source := newMoveE2EReceiver(t, autoMoveSource, log)
	target := newMoveE2EReceiver(t, autoMoveTarget, log)
	installMoveE2EReceivers(t, log, source, target)

	jobID, sourceRun := f.job.ID, f.receivers.sourceRun
	// The source runner holds the queued attempt and the cordon the
	// controller's database acknowledged.
	source.seed(
		opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: jobID, RunID: sourceRun, Cmd: "true"}},
		opsqueue.NewHostAdmissionCommand(f.generation, true),
	)
	if !source.load().IsPending(jobID) {
		t.Fatal("source runner does not hold the queued attempt")
	}

	h := f.open()
	deps := realMoveDeps(f)
	advance := func() AutomaticMoveStep {
		t.Helper()
		step, err := AdvanceAutomaticMove(context.Background(), deps, h.IntentID)
		if err != nil {
			t.Fatalf("AdvanceAutomaticMove: %v", err)
		}
		return step
	}

	var phases []db.AutomaticMovePhase
	var last AutomaticMoveStep
	terminal := false
	for i := 0; i < 40 && !terminal; i++ {
		step := advance()
		phases = append(phases, step.Phase)
		last = step
		switch step.Kind {
		case AutomaticMoveStepTerminal:
			terminal = true
		case AutomaticMoveStepConflict:
			t.Fatalf("handoff conflicted at %s: %s (phases %v)", step.Phase, step.Reason, phases)
		case AutomaticMoveStepPending:
			// Receivers apply what was published; then the daemon's host
			// sync observes both hosts.
			source.tick()
			target.tick()
			syncBothHosts(t, f)
		}
		// Authority never leaves the source before the retirement receipt:
		// a destination that has only held the add must not be authoritative.
		if durable := f.handoff(h.IntentID).Phase; durable == db.AutomaticMovePhaseTargetPending || durable == db.AutomaticMovePhaseTargetHeld {
			if f.latestRun() != sourceRun {
				t.Fatalf("authority left the source at phase %s", durable)
			}
		}
	}
	if !terminal {
		t.Fatalf("handoff did not terminate; last step %s/%s action=%s reason=%q; durable %s\nsource commands %v pending=%t\ntarget commands %v pending=%t\nlast host traffic:\n  %s",
			last.Kind, last.Phase, last.Action, last.Reason, f.handoff(h.IntentID).Phase,
			source.commandOps(), source.load().IsPending(jobID),
			target.commandOps(), target.load().IsPending(jobID),
			strings.Join(log.tail(40), "\n  "))
	}

	// Controller's durable record.
	final := f.snapshot(h.IntentID)
	if final.IntentState != db.MoveIntentStateConfirmed || final.RetirementOutcome != db.MoveSourceRetirementRetired ||
		!final.Held || !final.Armed || !final.Confirmed || !final.Released || final.TargetAbandoned != "" {
		t.Fatalf("final handoff state = %+v", final)
	}
	if f.latestRun() != h.TargetRunID {
		t.Fatalf("latest attempt = %d, want the destination's %d", f.latestRun(), h.TargetRunID)
	}
	if reason := f.abandonedReason(sourceRun); reason != db.AttemptAbandonedMoveTargetAccepted {
		t.Fatalf("source attempt abandoned as %q", reason)
	}

	// The source runner retired the exact queued attempt without starting it.
	srcState := source.load()
	if srcState.IsPending(jobID) || !srcState.AttemptCanceled(jobID, sourceRun) {
		t.Fatalf("source runner still queues the job or did not fence the attempt (pending=%t)", srcState.IsPending(jobID))
	}
	if _, running := srcState.GetRunning(strconv.FormatInt(jobID, 10)); running {
		t.Fatal("source runner started the job")
	}
	if _, err := os.Stat(filepath.Join(source.queueDir, fmt.Sprintf("job-%d.json", jobID))); !os.IsNotExist(err) {
		t.Fatalf("retired source descriptor remains: %v", err)
	}

	// The destination runner queues the job, and never started it.
	tgtState := target.load()
	if !tgtState.IsPending(jobID) {
		t.Fatal("destination runner does not queue the released job")
	}
	if _, running := tgtState.GetRunning(strconv.FormatInt(jobID, 10)); running {
		t.Fatal("destination runner started the job during the handoff")
	}

	// The destination's sources were shipped before it was queued anything.
	syncedAt := log.index("sync:" + autoMoveTarget)
	if syncedAt < 0 {
		t.Fatalf("the job's sources were never shipped to the destination: %v", log.tail(10000))
	}

	// Every add the destination received is for the destination's own attempt
	// of this job; the first is the held add carrying the move intent. A later
	// add is the ordinary dispatch of the now-released queued job, which the
	// runner treats as a duplicate of the same attempt.
	var adds []opsqueue.QueueCommand
	for _, c := range target.commands() {
		if c.Op == opsqueue.OpAdd {
			adds = append(adds, c)
		}
	}
	if len(adds) == 0 {
		t.Fatalf("destination received no add: %v", target.commandOps())
	}
	for i, c := range adds {
		if c.Job == nil || c.Job.ID != jobID || c.Job.RunID != h.TargetRunID {
			t.Fatalf("destination add %d is for another attempt: %+v (want job %d run %d)", i, c.Job, jobID, h.TargetRunID)
		}
	}
	if adds[0].Job.HeldForMoveIntentID != h.IntentID {
		t.Fatalf("destination's first add is not held for intent %d: %+v", h.IntentID, adds[0].Job)
	}
	if got := tgtState.PendingRuns[strconv.FormatInt(jobID, 10)]; got != h.TargetRunID {
		t.Fatalf("destination queues run %d, want %d", got, h.TargetRunID)
	}
	// The source never received an add beyond the seeded one.
	if n := source.count(opsqueue.OpAdd); n != 1 {
		t.Fatalf("source received %d adds (%v), want only the seeded one", n, source.commandOps())
	}
	f.requireNoStop()
}

// The scheduler starts the queued source after the retirement is published
// but before the source runner applies it. The real receiver, not the
// controller's earlier observation, decides: the source keeps running, the
// destination's held attempt is canceled through host sync, and the job is
// never started on the destination. A duplicate run is the failure this guards.
func TestAutomaticMoveSourceStartedFirstCancelsTheDestinationThroughRealReceivers(t *testing.T) {
	f := newAutomaticMoveFixture(t)
	log := &moveE2ELog{}
	source := newMoveE2EReceiver(t, autoMoveSource, log)
	target := newMoveE2EReceiver(t, autoMoveTarget, log)
	installMoveE2EReceivers(t, log, source, target)

	jobID, sourceRun := f.job.ID, f.receivers.sourceRun
	source.seed(
		opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: jobID, RunID: sourceRun, Cmd: "true"}},
		opsqueue.NewHostAdmissionCommand(f.generation, true),
	)

	h := f.open()
	deps := realMoveDeps(f)
	started := false
	terminal := false
	var last AutomaticMoveStep
	for i := 0; i < 40 && !terminal; i++ {
		step, err := AdvanceAutomaticMove(context.Background(), deps, h.IntentID)
		if err != nil {
			t.Fatalf("AdvanceAutomaticMove: %v", err)
		}
		last = step
		switch step.Kind {
		case AutomaticMoveStepTerminal:
			terminal = true
		case AutomaticMoveStepConflict:
			t.Fatalf("handoff conflicted at %s: %s", step.Phase, step.Reason)
		case AutomaticMoveStepPending:
			if step.Action == AutomaticMoveActionPublishRetirement && !started {
				// The scheduler admits the queued source before the receiver
				// applies the retirement that is already in its log.
				state := source.load()
				if !state.AdmitRunningAttempt(jobID, 0, runner.RunningJobState{RunID: sourceRun, StartedAt: time.Now().Unix()}) {
					t.Fatal("scheduler admission of the queued source refused")
				}
				if err := state.Save(source.statePath()); err != nil {
					t.Fatal(err)
				}
				started = true
			}
			source.tick()
			target.tick()
			syncBothHosts(t, f)
		}
	}
	if !started {
		t.Fatal("the retirement was never published, so the race was not exercised")
	}
	if !terminal {
		t.Fatalf("handoff did not terminate; last step %s/%s %q; durable %s\nsource commands %v\ntarget commands %v",
			last.Kind, last.Phase, last.Reason, f.handoff(h.IntentID).Phase, source.commandOps(), target.commandOps())
	}
	// Let host sync deliver the destination cancellation the controller owes.
	for range 3 {
		source.tick()
		target.tick()
		syncBothHosts(t, f)
	}

	if phase := f.handoff(h.IntentID).Phase; phase != db.AutomaticMovePhaseSourceWon && phase != db.AutomaticMovePhaseCanceled {
		t.Fatalf("handoff ended at %s, want source_won or canceled", phase)
	}
	// The source keeps authority and keeps running.
	if f.latestRun() != sourceRun {
		t.Fatalf("latest attempt = %d, want the source's %d", f.latestRun(), sourceRun)
	}
	srcState := source.load()
	if running, ok := srcState.GetRunning(strconv.FormatInt(jobID, 10)); !ok || running.RunID != sourceRun || srcState.AttemptCanceled(jobID, sourceRun) {
		t.Fatal("the started source was disturbed by the handoff")
	}
	// The destination never ran the job and no longer queues it.
	tgtState := target.load()
	if _, running := tgtState.GetRunning(strconv.FormatInt(jobID, 10)); running {
		t.Fatal("DUPLICATE RUN: the destination started the job while the source ran")
	}
	if tgtState.IsPending(jobID) && !tgtState.AttemptCanceled(jobID, h.TargetRunID) {
		t.Fatalf("destination still queues the job unfenced after the source won (target commands %v)", target.commandOps())
	}
	f.requireNoStop()
}
