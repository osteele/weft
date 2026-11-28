package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/ssh"
)

// cordonCLIReceiver stands in for one SSH-transport inventory host. Only the
// SSH command runner is replaced: state reads return the runner state the
// test serves, and appends are decoded as the queue runner would read them.
type cordonCLIReceiver struct {
	t           *testing.T
	host        string
	mu          sync.Mutex
	state       []byte
	unreachable bool
	appended    []opsqueue.QueueCommand
}

func newCordonCLIReceiver(t *testing.T, host string) *cordonCLIReceiver {
	t.Helper()
	db.SetupTestDB(t)
	t.Cleanup(config.SetConfigPathsForTesting(filepath.Join(t.TempDir(), "config.toml"), ""))
	receiver := &cordonCLIReceiver{t: t, host: host}
	t.Cleanup(ssh.SetRunner(receiver.run))
	return receiver
}

// serve publishes the runner state the next read returns.
func (r *cordonCLIReceiver) serve(state opsqueue.RunnerState) {
	r.t.Helper()
	data, err := json.Marshal(state)
	if err != nil {
		r.t.Fatal(err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state = data
}

// serveFresh publishes a current-protocol runner holding the given policy.
func (r *cordonCLIReceiver) serveFresh(generation int64, cordoned bool) {
	r.serve(opsqueue.RunnerState{
		QueueProtocolVersion: opsqueue.QueueProtocolVersionHostAdmission,
		UpdatedAt:            time.Now().Unix(),
		AdmissionGeneration:  generation,
		AdmissionCordoned:    cordoned,
	})
}

func (r *cordonCLIReceiver) setUnreachable(unreachable bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unreachable = unreachable
}

func (r *cordonCLIReceiver) appends() []opsqueue.QueueCommand {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]opsqueue.QueueCommand(nil), r.appended...)
}

func (r *cordonCLIReceiver) run(host, command string) (string, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if host != r.host {
		return "", "unexpected host " + host, errors.New("exit status 255")
	}
	if r.unreachable {
		return "", "ssh: connect to host " + host + " port 22: Connection refused", errors.New("exit status 255")
	}
	if command == "cat "+opsqueue.StateFilePath() {
		if r.state == nil {
			return "", "cat: " + opsqueue.StateFilePath() + ": No such file or directory", errors.New("exit status 1")
		}
		return string(r.state), "", nil
	}
	const printfPrefix = `printf '%s\n' '`
	suffix := `' >> ` + opsqueue.CommandsFilePath()
	start := strings.Index(command, printfPrefix)
	if start >= 0 && strings.HasSuffix(command, suffix) {
		line := strings.ReplaceAll(command[start+len(printfPrefix):len(command)-len(suffix)], `'\''`, `'`)
		var queued opsqueue.QueueCommand
		if err := json.Unmarshal([]byte(line), &queued); err != nil {
			return "", err.Error(), errors.New("exit status 1")
		}
		r.appended = append(r.appended, queued)
		return "", "", nil
	}
	return "", "unexpected command: " + command, errors.New("exit status 127")
}

// runCordonCLI runs a command through the root command and returns stdout.
// The command must succeed: a delivery failure never fails a cordon.
func runCordonCLI(t *testing.T, args ...string) string {
	t.Helper()
	var out bytes.Buffer
	previousArgs := rootCmd.Flags().Args()
	previousOut := rootCmd.OutOrStdout()
	rootCmd.SetOut(&out)
	rootCmd.SetArgs(args)
	_, err := rootCmd.ExecuteC()
	rootCmd.SetOut(previousOut)
	rootCmd.SetArgs(previousArgs)
	instanceCordonReason = ""
	if err != nil {
		t.Fatalf("weft %s: %v (output %q)", strings.Join(args, " "), err, out.String())
	}
	return out.String()
}

// requireCommittedPolicy reads the placement cordon and admission policy
// through a fresh connection to the database the command wrote.
func requireCommittedPolicy(t *testing.T, host string, generation int64, cordoned bool) *db.InventoryHostAdmission {
	t.Helper()
	database, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	ctx := context.Background()
	placement, _, err := db.IsInventoryExecutionTargetCordoned(ctx, database, host)
	if err != nil || placement != cordoned {
		t.Fatalf("placement cordon = %t, %v; want %t", placement, err, cordoned)
	}
	policy, err := db.GetInventoryHostAdmission(ctx, database, host)
	if err != nil || policy == nil || policy.Generation != generation || policy.Cordoned != cordoned {
		t.Fatalf("admission policy = %+v, %v; want generation %d cordoned=%t", policy, err, generation, cordoned)
	}
	return policy
}

func requireLine(t *testing.T, output string, want ...string) {
	t.Helper()
	for _, fragment := range want {
		if !strings.Contains(output, fragment) {
			t.Fatalf("output %q lacks %q", output, fragment)
		}
	}
}

func refuseLine(t *testing.T, output string, forbidden ...string) {
	t.Helper()
	for _, fragment := range forbidden {
		if strings.Contains(output, fragment) {
			t.Fatalf("output %q contains %q", output, fragment)
		}
	}
}

// A fresh cordon is published, not acknowledged; the same cordon re-run once
// the runner holds it is acknowledged from that fresh state, keeps its
// generation, and is not re-sent.
func TestInstanceCordonReportsPublishedThenAcknowledged(t *testing.T) {
	const host = "cordon-cli-ack"
	receiver := newCordonCLIReceiver(t, host)
	receiver.serveFresh(0, false)

	out := runCordonCLI(t, "instance", "cordon", host, "--reason", "maintenance")
	requireLine(t, out, "Host "+host+" cordoned (maintenance).",
		"Runner enforcement: published (cordon generation 1 was sent to the runner on "+host)
	refuseLine(t, out, "acknowledged (")
	policy := requireCommittedPolicy(t, host, 1, true)
	if policy.Delivery() != db.HostAdmissionDeliveryPublished || policy.RemoteDrainAcknowledged() {
		t.Fatalf("published cordon recorded as %s", policy.Delivery())
	}
	sent := receiver.appends()
	if len(sent) != 1 || sent[0].Op != opsqueue.OpHostAdmission || sent[0].AdmissionGeneration != 1 || !sent[0].AdmissionCordoned {
		t.Fatalf("appended = %+v, want one host_admission generation 1 cordon", sent)
	}

	receiver.serveFresh(1, true)
	out = runCordonCLI(t, "instance", "cordon", host, "--reason", "maintenance")
	requireLine(t, out, "Runner enforcement: acknowledged (the runner on "+host+" reports cordon generation 1).")
	if !requireCommittedPolicy(t, host, 1, true).RemoteDrainAcknowledged() {
		t.Fatal("exact fresh runner state did not acknowledge the cordon")
	}
	if got := len(receiver.appends()); got != 1 {
		t.Fatalf("acknowledged cordon was re-sent: %d appends", got)
	}

	// Uncordon is a real flip: a new generation, published the same way.
	out = runCordonCLI(t, "instance", "uncordon", host)
	requireLine(t, out, "Host "+host+" uncordoned.",
		"Runner enforcement: published (uncordon generation 2 was sent to the runner on "+host)
	requireCommittedPolicy(t, host, 2, false)
	if sent := receiver.appends(); len(sent) != 2 || sent[1].AdmissionGeneration != 2 || sent[1].AdmissionCordoned {
		t.Fatalf("uncordon appended %+v", sent)
	}
}

// Every failure leaves the committed cordon in place, succeeds, and says the
// state is unknown (or not enforced) instead of published or acknowledged.
func TestInstanceCordonFailedDeliveryCommitsCordonAndReportsState(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(*cordonCLIReceiver)
		want    []string
	}{
		{
			name:    "transport failure",
			prepare: func(r *cordonCLIReceiver) { r.setUnreachable(true) },
			want:    []string{"Runner enforcement: unknown (", "Connection refused", "will retry at next sync."},
		},
		{
			name: "stale runner state",
			prepare: func(r *cordonCLIReceiver) {
				r.serve(opsqueue.RunnerState{
					QueueProtocolVersion: opsqueue.QueueProtocolVersionHostAdmission,
					UpdatedAt:            time.Now().Add(-10 * time.Minute).Unix(),
				})
			},
			want: []string{"Runner enforcement: unknown (", "no fresh observation", "will retry at next sync."},
		},
		{
			name: "malformed runner state",
			prepare: func(r *cordonCLIReceiver) {
				r.serve(opsqueue.RunnerState{
					QueueProtocolVersion: opsqueue.QueueProtocolVersionHostAdmission,
					UpdatedAt:            time.Now().Unix(),
					AdmissionGeneration:  0,
					AdmissionCordoned:    true,
				})
			},
			want: []string{"Runner enforcement: unknown (", "malformed admission state", "will retry at next sync."},
		},
		{
			name: "missing runner state",
			prepare: func(r *cordonCLIReceiver) {
				r.mu.Lock()
				r.state = nil
				r.mu.Unlock()
			},
			want: []string{"Runner enforcement: unknown (", "will retry at next sync."},
		},
		{
			name: "runner older than protocol 7",
			prepare: func(r *cordonCLIReceiver) {
				r.serve(opsqueue.RunnerState{
					QueueProtocolVersion: opsqueue.QueueProtocolVersionHostAdmission - 1,
					UpdatedAt:            time.Now().Unix(),
				})
			},
			want: []string{"Runner enforcement: not enforced (the runner on cordon-cli-fail is older than queue protocol 7; nothing was sent)", "weft queue update"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const host = "cordon-cli-fail"
			receiver := newCordonCLIReceiver(t, host)
			receiver.serveFresh(0, false)
			tc.prepare(receiver)

			out := runCordonCLI(t, "instance", "cordon", host)
			requireLine(t, out, "Host "+host+" cordoned.")
			requireLine(t, out, tc.want...)
			refuseLine(t, out, "Runner enforcement: published", "Runner enforcement: acknowledged")
			policy := requireCommittedPolicy(t, host, 1, true)
			if policy.RemoteDrainAcknowledged() {
				t.Fatalf("failed delivery recorded as a remote drain: %+v", policy)
			}
			if sent := receiver.appends(); len(sent) != 0 {
				t.Fatalf("failed delivery appended %+v", sent)
			}

			// The same failure on uncordon also commits and reports.
			out = runCordonCLI(t, "instance", "uncordon", host)
			requireLine(t, out, "Host "+host+" uncordoned.")
			requireLine(t, out, tc.want...)
			requireCommittedPolicy(t, host, 2, false)
		})
	}
}

// Re-running cordon on a cordoned host, with or without a new reason and
// whatever the delivery outcome, never advances the generation; a real flip
// does (positive control that the generation is live).
func TestInstanceCordonRepeatedOnCordonedHostKeepsOneGeneration(t *testing.T) {
	const host = "cordon-cli-repeat"
	receiver := newCordonCLIReceiver(t, host)
	receiver.setUnreachable(true)

	runCordonCLI(t, "instance", "cordon", host)
	requireCommittedPolicy(t, host, 1, true)
	runCordonCLI(t, "instance", "cordon", host)
	requireCommittedPolicy(t, host, 1, true)
	runCordonCLI(t, "instance", "cordon", host, "--reason", "still draining")
	requireCommittedPolicy(t, host, 1, true)

	receiver.setUnreachable(false)
	receiver.serveFresh(0, false)
	out := runCordonCLI(t, "instance", "cordon", host)
	requireLine(t, out, "published (cordon generation 1 ")
	requireCommittedPolicy(t, host, 1, true)

	runCordonCLI(t, "instance", "uncordon", host)
	requireCommittedPolicy(t, host, 2, false)
	runCordonCLI(t, "instance", "cordon", host)
	requireCommittedPolicy(t, host, 3, true)
}
