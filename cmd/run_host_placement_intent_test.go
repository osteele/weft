package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placementintent"
)

const (
	intentOrderSubmittedCommand = "python train.py"
	// The script's pre-install metadata is prepended to the submitted command,
	// so this is the string recorded on the job.
	intentOrderRecordedCommand = "echo prepared && python train.py"
)

// writeIntentOrderIntent writes a valid new-admission pool intent that binds the
// given command digest.
func writeIntentOrderIntent(t *testing.T, boundCommand string) string {
	t.Helper()
	intent := &placementintent.Intent{
		SchemaVersion: placementintent.Schema,
		Mode:          "pool",
		Consumer:      "agent-offload",
		Candidates:    []string{"host-alpha", "host-beta"},
		CommandSHA256: placementintent.CommandDigest(boundCommand),
		SDKRequest: placementintent.Request{
			SchemaVersion:  placementintent.RequestSchema,
			Binding:        placementintent.Binding{IdempotencyKey: "original-task", ContextSHA256: strings.Repeat("a", 64)},
			Candidate:      placementintent.Candidate{Host: "host-alpha"},
			Worker:         json.RawMessage(`{"status_executable":"agent-offload-worker","run_executable":"agent-offload-task-worker","bin_dir":null,"bundle_id":null,"execution_source_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","protocol_version":2}`),
			Subject:        json.RawMessage(`{"harness":"omp","surface":"offload-task","selector":"original-selector","tool_policy":"workspace-write-no-shell","profile":null,"transport":"weft"}`),
			Requester:      json.RawMessage(`{"host":"original-requester","user":"operator"}`),
			Limits:         json.RawMessage(`{"max_cost_usd":0,"max_wall_seconds":3600}`),
			ConsumerPolicy: json.RawMessage(`{"role":"coding","original_server_policy_request":null,"original_server_policy_decision":null}`),
		},
		ConsumerContext: json.RawMessage(`{"schema_version":"agent-offload.placement-context/v1","original":"retained-context"}`),
	}
	data, err := json.Marshal(intent)
	if err != nil {
		t.Fatalf("encode intent: %v", err)
	}
	path := filepath.Join(t.TempDir(), "intent.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write intent: %v", err)
	}
	return path
}

// runWithIntentOrderScript submits `python train.py` for a script whose
// pre-install metadata rewrites the command, attaching the intent file and
// naming host as --host ("" means the default auto-placement), without
// contacting any host.
func runWithIntentOrderScript(t *testing.T, intentPath, host string) error {
	t.Helper()
	// Every submission gets its own database, so the job counts these tests
	// assert do not depend on which tests ran before them.
	db.SetupTestDB(t)
	resetRunGlobals(t)
	inventory.UseTestHosts(t)
	origEnsure := ensureDaemonStartedFunc
	t.Cleanup(func() { ensureDaemonStartedFunc = origEnsure })
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	origRecord := recordQueuedJobMutationFunc
	t.Cleanup(func() { recordQueuedJobMutationFunc = origRecord })
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}

	dir := t.TempDir()
	script := "# /// script\n#\n# [tool.weft]\n# pre-install = \"echo prepared\"\n# ///\nprint(\"train\")\n"
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	runHost = host
	runNoSync = true
	runDir = dir

	command := newRunTestCommand()
	command.Flags().StringVar(&runHostPlacementIntentFile, "host-placement-intent", "", "")
	t.Cleanup(func() { runHostPlacementIntentFile = "" })
	if err := command.Flags().Set("host-placement-intent", intentPath); err != nil {
		t.Fatalf("set host-placement-intent: %v", err)
	}
	var out bytes.Buffer
	command.SetOut(&out)
	command.SetErr(&out)
	return runRun(command, []string{intentOrderSubmittedCommand})
}

func listIntentOrderJobs(t *testing.T) []*db.Job {
	t.Helper()
	database, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer database.Close()
	jobs, err := db.ListJobsWithMaxAge(database, "", "", 100, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	return jobs
}

// The intent is checked against the command that will be recorded, so script
// metadata that rewrites the submitted command cannot leave behind an intent
// that every later digest check (queue edit attachment, qualification) rejects.
func TestRunRefusesIntentBoundToCommandRewrittenByScriptMetadata(t *testing.T) {
	err := runWithIntentOrderScript(t, writeIntentOrderIntent(t, intentOrderSubmittedCommand), "host-alpha")
	if err == nil {
		t.Fatal("run accepted an intent that does not bind the command recorded after script metadata")
	}
	if !strings.Contains(err.Error(), "does not bind the exact job command") {
		t.Fatalf("run failed for the wrong reason: %v", err)
	}
	if jobs := listIntentOrderJobs(t); len(jobs) != 0 {
		t.Fatalf("refused admission recorded %d job(s), want none", len(jobs))
	}
}

func TestRunStoresIntentBoundToRecordedCommand(t *testing.T) {
	if err := runWithIntentOrderScript(t, writeIntentOrderIntent(t, intentOrderRecordedCommand), "host-alpha"); err != nil {
		t.Fatalf("run refused an intent that binds the recorded command: %v", err)
	}
	jobs := listIntentOrderJobs(t)
	if len(jobs) != 1 {
		t.Fatalf("jobs = %d, want the single submitted job", len(jobs))
	}
	job := jobs[0]
	if job.Command != intentOrderRecordedCommand {
		t.Fatalf("recorded command = %q, want %q", job.Command, intentOrderRecordedCommand)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.HostPlacementIntent == nil {
		t.Fatalf("admitted job lost its pool intent: %+v", job.CLIResourceOverrides)
	}
	if host := job.CLIResourceOverrides.Host; host != "" {
		t.Fatalf("pool-intent job kept a permanent host pin %q", host)
	}
	if !job.CLIResourceOverrides.PinsPlacement() {
		t.Fatal("pool-intent job is not treated as pinned against automatic placement")
	}
}

// Without --host, the default auto-placement has no host to validate yet. The
// candidate the producer qualified is then the initial pool member, so the job
// is admitted onto it and keeps its pool authority.
func TestRunWithoutHostAdmitsOntoTheIntentsQualifiedCandidate(t *testing.T) {
	if err := runWithIntentOrderScript(t, writeIntentOrderIntent(t, intentOrderRecordedCommand), ""); err != nil {
		t.Fatalf("run without --host refused a valid pool intent: %v", err)
	}
	jobs := listIntentOrderJobs(t)
	if len(jobs) != 1 {
		t.Fatalf("jobs = %d, want the single submitted job", len(jobs))
	}
	job := jobs[0]
	if job.Host != "host-alpha" {
		t.Fatalf("job host = %q, want the intent's qualified candidate host-alpha", job.Host)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.HostPlacementIntent == nil {
		t.Fatalf("admitted job lost its pool intent: %+v", job.CLIResourceOverrides)
	}
}

// Defaulting the initial host must not widen the pool: an explicit host outside
// the intent's candidates is still refused and records nothing.
func TestRunStillRefusesAnExplicitHostOutsideThePool(t *testing.T) {
	err := runWithIntentOrderScript(t, writeIntentOrderIntent(t, intentOrderRecordedCommand), "host-gamma")
	if err == nil {
		t.Fatal("run admitted a host outside the original placement pool")
	}
	if !strings.Contains(err.Error(), "outside original placement pool") {
		t.Fatalf("run failed for the wrong reason: %v", err)
	}
	if jobs := listIntentOrderJobs(t); len(jobs) != 0 {
		t.Fatalf("refused admission recorded %d job(s), want none", len(jobs))
	}
}
