package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
)

var tagTestPinHash = strings.Repeat("a", 64)

// queuedDescriptorHost runs the actual SSH shell command and queue command
// processor against a private home. No production runner or host is contacted.
type queuedDescriptorHost struct {
	jobID                  int64
	offline                bool
	commands               []string
	home                   string
	queueDir               string
	state                  *runner.State
	receiver               *runner.CommandProcessor
	suppressAcknowledgment bool
}

func installQueuedDescriptorHost(t *testing.T, job *db.Job) *queuedDescriptorHost {
	t.Helper()
	home := t.TempDir()
	queueDir := filepath.Join(home, ".cache", "weft", "queue")
	if err := os.MkdirAll(queueDir, 0755); err != nil {
		t.Fatal(err)
	}
	state := runner.NewState()
	state.AddPending(job.ID)
	if job.LatestRunID == nil {
		t.Fatal("queued descriptor fixture has no run ID")
	}
	if state.PendingRuns == nil {
		state.PendingRuns = make(map[string]int64)
	}
	state.PendingRuns[strconv.FormatInt(job.ID, 10)] = *job.LatestRunID
	state.SetAgentIdentity("private-tag-fixture", opsqueue.QueueProtocolVersion)
	if err := state.Save(filepath.Join(home, strings.TrimPrefix(opsqueue.StateFilePath(), "~/"))); err != nil {
		t.Fatal(err)
	}
	initial := opsqueue.CommandJob{
		ID: job.ID, RunID: *job.LatestRunID, Dir: job.WorkingDir, Cmd: job.Command,
		Tags: job.Tags, OutputDirs: job.OutputDirs,
		SourceSHA: tagTestPinHash, SourceR2Key: dataplane.SourceClosureReceiptV2(tagTestPinHash),
		SourceManifest: &opsqueue.SourceManifest{SHA256: tagTestPinHash},
	}
	data, err := json.Marshal(initial)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(queueDir, fmt.Sprintf("job-%d.json", job.ID)), data, 0644); err != nil {
		t.Fatal(err)
	}
	h := &queuedDescriptorHost{jobID: job.ID, home: home, queueDir: queueDir, state: state,
		receiver: runner.NewCommandProcessor(filepath.Join(home, strings.TrimPrefix(opsqueue.CommandsFilePath(), "~/")), queueDir, filepath.Join(home, "logs"))}
	t.Cleanup(ssh.SetRunner(func(host, command string) (string, string, error) {
		h.commands = append(h.commands, command)
		if h.offline {
			return "", "ssh: connect to host " + host + " port 22: Connection timed out", fmt.Errorf("exit status 255")
		}
		if idText, ok := strings.CutPrefix(command, "~/.cache/weft/bin/weft-agent queue-source-inspect "); ok {
			jobID, err := strconv.ParseInt(idText, 10, 64)
			if err != nil {
				return "", "", err
			}
			payload := opsqueue.RunnerPayloadState{Observation: opsqueue.ObservationUnknown}
			stored, err := runner.ReadJobFile(queueDir, jobID)
			if err != nil {
				payload.Detail = err.Error()
			} else if stored.ID == jobID && stored.RunID > 0 {
				payload = opsqueue.ObserveQueuedPayload(stored)
			}
			data, err := json.Marshal(opsqueue.QueuedSourceObservation{
				APIVersion: opsqueue.QueuedSourceObservationVersion, JobID: jobID,
				ObservedAt: time.Now().Unix(), StateUpdatedAt: state.UpdatedAt,
				AgentVersion: state.AgentVersion, QueueProtocolVersion: state.QueueProtocolVersion,
				Payload: payload,
			})
			return string(data), "", err
		}
		cmd := exec.Command("/bin/bash", "-c", command)
		cmd.Dir = home
		cmd.Env = append(os.Environ(), "HOME="+home)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return "", string(out), err
		}
		if _, err := h.receiver.ProcessCommands(state); err != nil {
			return "", "", err
		}
		if h.suppressAcknowledgment {
			state.AppliedUpdates = nil
		}
		if err := state.Save(filepath.Join(home, strings.TrimPrefix(opsqueue.StateFilePath(), "~/"))); err != nil {
			return "", "", err
		}
		return string(out), "", nil
	}))
	return h
}

func queuedDescriptor(t *testing.T, host *queuedDescriptorHost) opsqueue.CommandJob {
	t.Helper()
	desc, err := runner.ReadJobFile(host.queueDir, host.jobID)
	if err != nil {
		t.Fatal(err)
	}
	return *desc
}

// useDirectTagWriter routes tag commands through the single-writer fallback,
// the same write the daemon's set_job_tag handler performs, so a daemon on
// the test machine never receives the mutation.
func useDirectTagWriter(t *testing.T) {
	t.Helper()
	orig := setJobTagMutationFunc
	t.Cleanup(func() { setJobTagMutationFunc = orig })
	setJobTagMutationFunc = db.SetJobTagContext
}

func forbidSourceSync(t *testing.T) {
	t.Helper()
	t.Cleanup(srcsync.SetSyncFunc(func(host, _, _ string, _ []string) error {
		t.Errorf("tag change synced sources to %s", host)
		return nil
	}))
}

// recordPinnedInventoryJob records a queued job on inventory host hostA with
// a submit-time source pin, the shape of the Studio jobs whose descriptors
// kept a removed benchmark-isolation tag.
func recordPinnedInventoryJob(t *testing.T, database *sql.DB, tags []string) *db.Job {
	t.Helper()
	id, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		Host:       "hostA",
		WorkingDir: "/tmp/tagged",
		Command:    `printf '%s\n' "$HOME" '$(printf unverified)'`,
		Tags:       tags,
		OutputDirs: []string{"results"},
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{
			Hash:  tagTestPinHash,
			Roots: []db.JobSourcePinRootMetadata{{MountBasename: "tagged", Hash: strings.Repeat("b", 64), R2Key: "sources/root.tar.gz"}},
		}}},
	})
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.LatestRunID == nil || !job.HasInventoryHost() || job.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("fixture is not a queued inventory attempt: %+v", job)
	}
	return job
}

// assertSameQueuedAttempt checks that the tag change left the job on the
// attempt it already had: still queued on the same host, no new attempt.
func assertSameQueuedAttempt(t *testing.T, database *sql.DB, before *db.Job, attempts int) *db.Job {
	t.Helper()
	after, err := db.GetJobByID(database, before.ID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if after.EffectiveStatus() != db.StatusQueued || after.Host != before.Host {
		t.Fatalf("job moved to %s on %q, want queued on %q", after.EffectiveStatus(), after.Host, before.Host)
	}
	if after.LatestRunID == nil || *after.LatestRunID != *before.LatestRunID {
		t.Fatalf("latest attempt = %v, want %d", after.LatestRunID, *before.LatestRunID)
	}
	if got := countJobAttempts(t, database, before.ID); got != attempts {
		t.Fatalf("attempts = %d, want %d", got, attempts)
	}
	return after
}

// assertCanonicalDescriptor checks the identity a rewrite must keep: the
// exact attempt, the unchanged command and directory, the pinned source
// closure and the declared outputs.
func assertCanonicalDescriptor(t *testing.T, desc opsqueue.CommandJob, job *db.Job) {
	t.Helper()
	if desc.ID != job.ID || desc.RunID != *job.LatestRunID {
		t.Fatalf("descriptor job/run = %d/%d, want %d/%d", desc.ID, desc.RunID, job.ID, *job.LatestRunID)
	}
	if desc.Dir != job.WorkingDir || !strings.HasSuffix(desc.Cmd, job.Command) {
		t.Fatalf("descriptor dir/cmd = %q/%q, want %q/%q", desc.Dir, desc.Cmd, job.WorkingDir, job.Command)
	}
	if desc.SourceManifest == nil || desc.SourceManifest.SHA256 != tagTestPinHash || desc.SourceSHA != tagTestPinHash ||
		desc.SourceR2Key != dataplane.SourceClosureReceiptV2(tagTestPinHash) {
		t.Fatalf("descriptor lost the pinned source closure: manifest=%+v sha=%q key=%q", desc.SourceManifest, desc.SourceSHA, desc.SourceR2Key)
	}
	if !reflect.DeepEqual(desc.OutputDirs, []string{"results"}) {
		t.Fatalf("descriptor output dirs = %v, want [results]", desc.OutputDirs)
	}
}

func TestTagRemoveRewritesQueuedDescriptorWithNoTagsLeft(t *testing.T) {
	database := db.SetupTestDB(t)
	useDirectTagWriter(t)
	forbidSourceSync(t)
	job := recordPinnedInventoryJob(t, database, []string{db.TagBenchmark})
	attempts := countJobAttempts(t, database, job.ID)
	host := installQueuedDescriptorHost(t, job)

	captureStdout(t, func() {
		if err := runTagRemove(tagRemoveCmd, []string{strconv.FormatInt(job.ID, 10), db.TagBenchmark}); err != nil {
			t.Fatalf("runTagRemove: %v", err)
		}
	})

	desc := queuedDescriptor(t, host)
	if len(desc.Tags) != 0 {
		t.Fatalf("descriptor tags = %v, want none", desc.Tags)
	}
	assertCanonicalDescriptor(t, desc, job)
	after := assertSameQueuedAttempt(t, database, job, attempts)
	if len(after.Tags) != 0 {
		t.Fatalf("stored tags = %v, want none", after.Tags)
	}
	if pending, err := db.HasPendingOperation(database, job.ID, db.OpUpdateQueuedJob); err != nil || pending {
		t.Fatalf("pending queue update after a delivered rewrite = %v (%v)", pending, err)
	}

	// Repeating the removal is how an already-stale descriptor is repaired:
	// the stored tags are unchanged, and the descriptor is rewritten again.
	captureStdout(t, func() {
		if err := runTagRemove(tagRemoveCmd, []string{strconv.FormatInt(job.ID, 10), db.TagBenchmark}); err != nil {
			t.Fatalf("repeat runTagRemove: %v", err)
		}
	})
	if desc := queuedDescriptor(t, host); len(desc.Tags) != 0 || desc.RunID != *job.LatestRunID {
		t.Fatalf("idempotent removal changed the queued attempt: %+v", desc)
	}
	assertSameQueuedAttempt(t, database, job, attempts)
}

func TestTagAddWithHostOfflineLeavesPendingUpdateThatHostSyncApplies(t *testing.T) {
	database := db.SetupTestDB(t)
	useDirectTagWriter(t)
	forbidSourceSync(t)
	job := recordPinnedInventoryJob(t, database, []string{"exp-7"})
	attempts := countJobAttempts(t, database, job.ID)
	host := installQueuedDescriptorHost(t, job)
	host.offline = true

	captureStdout(t, func() {
		if err := runTagAdd(tagAddCmd, []string{strconv.FormatInt(job.ID, 10), db.TagExclusive}); err != nil {
			t.Fatalf("runTagAdd: %v", err)
		}
	})
	if got := queuedDescriptor(t, host); !reflect.DeepEqual(got.Tags, []string{"exp-7"}) {
		t.Fatalf("unreachable host descriptor changed before delivery: %+v", got)
	}
	pending, err := db.HasPendingOperation(database, job.ID, db.OpUpdateQueuedJob)
	if err != nil || !pending {
		t.Fatalf("offline tag change left no pending queue update: %v (%v)", pending, err)
	}
	assertSameQueuedAttempt(t, database, job, attempts)

	host.offline = false
	result, err := ops.ProcessDeferredQueueOps(database, "hostA", time.Second)
	if err != nil {
		t.Fatalf("ProcessDeferredQueueOps: %v", err)
	}
	if !result.HostContacted {
		t.Fatal("host sync did not contact the recovered receiver")
	}
	desc := queuedDescriptor(t, host)
	if want := []string{"exp-7", db.TagExclusive}; !reflect.DeepEqual(desc.Tags, want) {
		t.Fatalf("descriptor tags = %v, want %v", desc.Tags, want)
	}
	assertCanonicalDescriptor(t, desc, job)
	assertSameQueuedAttempt(t, database, job, attempts)
	if pending, err := db.HasPendingOperation(database, job.ID, db.OpUpdateQueuedJob); err != nil || pending {
		t.Fatalf("pending queue update kept after it was applied: %v (%v)", pending, err)
	}
}

func TestTagChangesWithoutQueuedDescriptorStayLocal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		tags    []string
		tag     string
		present bool
		state   string
	}{
		{name: "processed tag on queued job", tag: db.ProcessedTag, present: true, state: db.StatusQueued},
		{name: "user label on queued job", tags: []string{db.TagBenchmark}, tag: "exp-9", present: true, state: db.StatusQueued},
		{name: "placement tag on running job", tags: []string{db.TagBenchmark}, tag: db.TagBenchmark, state: db.StatusRunning},
		{name: "placement tag on completed job", tags: []string{db.TagBenchmark}, tag: db.TagBenchmark, state: db.StatusCompleted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			useDirectTagWriter(t)
			forbidSourceSync(t)
			job := recordPinnedInventoryJob(t, database, tc.tags)
			if tc.state != db.StatusQueued {
				if err := db.UpdateQueuedToRunning(database, job.ID); err != nil {
					t.Fatalf("mark running: %v", err)
				}
			}
			if tc.state == db.StatusCompleted {
				if err := db.UpdateAttemptCompletion(database, job.ID, 0, time.Now().Unix()); err != nil {
					t.Fatalf("mark completed: %v", err)
				}
			}
			before, err := db.GetJobByID(database, job.ID)
			if err != nil || before.EffectiveStatus() != tc.state {
				t.Fatalf("fixture status = %v (%v), want %s", before, err, tc.state)
			}
			attempts := countJobAttempts(t, database, job.ID)
			host := installQueuedDescriptorHost(t, job)

			args := []string{strconv.FormatInt(job.ID, 10), tc.tag}
			captureStdout(t, func() {
				cmd, run := tagRemoveCmd, runTagRemove
				if tc.present {
					cmd, run = tagAddCmd, runTagAdd
				}
				if err := run(cmd, args); err != nil {
					t.Fatalf("tag command: %v", err)
				}
			})

			if len(host.commands) != 0 {
				t.Fatalf("tag change contacted the host: %q", host.commands)
			}
			if pending, err := db.HasPendingDeferredOperationForJob(database, job.ID); err != nil || pending {
				t.Fatalf("tag change left deferred remote work: %v (%v)", pending, err)
			}
			after, err := db.GetJobByID(database, job.ID)
			if err != nil {
				t.Fatalf("reload job: %v", err)
			}
			if after.EffectiveStatus() != tc.state || after.LatestRunID == nil || *after.LatestRunID != *before.LatestRunID {
				t.Fatalf("job execution changed: status %s run %v, want %s run %d", after.EffectiveStatus(), after.LatestRunID, tc.state, *before.LatestRunID)
			}
			if got := countJobAttempts(t, database, job.ID); got != attempts {
				t.Fatalf("attempts = %d, want %d", got, attempts)
			}
			if has := slices.Contains(after.Tags, db.CanonicalizeTag(tc.tag)); has != tc.present {
				t.Fatalf("stored tags = %v, want %q present=%v", after.Tags, tc.tag, tc.present)
			}
		})
	}
}

func TestSchedulingTagAndBoundRefreshIntentCommitTogether(t *testing.T) {
	database := db.SetupTestDB(t)
	job := recordPinnedInventoryJob(t, database, []string{db.TagBenchmark})
	if _, err := database.Exec(`CREATE TEMP TRIGGER refuse_refresh
		BEFORE INSERT ON deferred_operations
		BEGIN SELECT RAISE(ABORT, 'refresh unavailable'); END`); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobTagContext(context.Background(), database, job.ID, db.TagBenchmark, false); err == nil {
		t.Fatal("tag mutation committed despite the refresh intent being rejected")
	}
	current, err := db.GetJobByID(database, job.ID)
	if err != nil || !current.HasTag(db.TagBenchmark) {
		t.Fatalf("failed transaction exposed an unpropagatable tag change: %+v, %v", current, err)
	}
	if _, err := database.Exec(`DROP TRIGGER refuse_refresh`); err != nil {
		t.Fatal(err)
	}
	// No CLI propagation follows this commit: host sync must recover the
	// intent after the client exits immediately after the tag transaction.
	if err := db.SetJobTagContext(context.Background(), database, job.ID, db.TagBenchmark, false); err != nil {
		t.Fatal(err)
	}
	pendingOps, err := db.GetDeferredOperations(database, job.Host)
	if err != nil {
		t.Fatal(err)
	}
	var boundRun int64
	for _, op := range pendingOps {
		if op.Operation == db.OpUpdateQueuedJob && op.JobID == job.ID {
			var binding struct {
				RunID int64 `json:"run_id"`
			}
			if err := json.Unmarshal([]byte(op.Payload), &binding); err != nil {
				t.Fatal(err)
			}
			boundRun = binding.RunID
		}
	}
	if boundRun != *job.LatestRunID {
		t.Fatalf("committed tag lost its exact-attempt refresh intent: got run %d, want %d", boundRun, *job.LatestRunID)
	}
	host := installQueuedDescriptorHost(t, job)
	if _, err := ops.ProcessDeferredQueueOps(database, job.Host, time.Second); err != nil {
		t.Fatal(err)
	}
	if got := queuedDescriptor(t, host); len(got.Tags) != 0 || got.RunID != boundRun {
		t.Fatalf("host sync did not recover the committed tag change on its original attempt: %+v", got)
	}
}

func TestQueuedTagUpdateDefersWithoutCompatibleReceiverEvidence(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(map[bool]string{false: "old receiver", true: "unobserved receiver"}[missing], func(t *testing.T) {
			database := db.SetupTestDB(t)
			useDirectTagWriter(t)
			job := recordPinnedInventoryJob(t, database, []string{db.TagBenchmark})
			host := installQueuedDescriptorHost(t, job)
			statePath := filepath.Join(host.home, strings.TrimPrefix(opsqueue.StateFilePath(), "~/"))
			if missing {
				if err := os.Remove(statePath); err != nil {
					t.Fatal(err)
				}
			} else {
				host.state.SetAgentIdentity("old-private-fixture", 2)
				if err := host.state.Save(statePath); err != nil {
					t.Fatal(err)
				}
			}
			var mutationErr error
			captureStdout(t, func() {
				mutationErr = runTagRemove(tagRemoveCmd, []string{strconv.FormatInt(job.ID, 10), db.TagBenchmark})
			})
			if mutationErr == nil {
				t.Fatal("incompatible or unknown receiver was reported as updated")
			}
			if got := queuedDescriptor(t, host); !slices.Equal(got.Tags, []string{db.TagBenchmark}) {
				t.Fatalf("unqualified receiver descriptor was changed: %+v", got)
			}
			if pending, err := db.HasPendingOperation(database, job.ID, db.OpUpdateQueuedJob); err != nil || !pending {
				t.Fatalf("unknown receiver lost durable refresh intent: %v, %v", pending, err)
			}
		})
	}
}

func TestUnboundRefreshDoesNotBlockAnIndependentQueuedJob(t *testing.T) {
	database := db.SetupTestDB(t)
	blocked := recordPinnedInventoryJob(t, database, []string{db.TagBenchmark})
	if err := db.AddDeferredOperation(database, blocked.Host, db.OpUpdateQueuedJob, blocked.ID, ""); err != nil {
		t.Fatal(err)
	}
	independent := recordPinnedInventoryJob(t, database, []string{db.TagBenchmark})
	if err := db.SetJobTagContext(context.Background(), database, independent.ID, db.TagBenchmark, false); err != nil {
		t.Fatal(err)
	}
	host := installQueuedDescriptorHost(t, independent)
	result, err := ops.ProcessDeferredQueueOps(database, independent.Host, time.Second)
	if err == nil {
		t.Fatal("unbound refresh was silently discarded")
	}
	if !result.HostContacted {
		t.Fatal("an unbound refresh blocked an independently bound update")
	}
	if got := queuedDescriptor(t, host); len(got.Tags) != 0 || got.RunID != *independent.LatestRunID {
		t.Fatalf("independent update was not applied to its original attempt: %+v", got)
	}
	if pending, err := db.HasPendingOperation(database, blocked.ID, db.OpUpdateQueuedJob); err != nil || !pending {
		t.Fatalf("unbound intent was lost: %v, %v", pending, err)
	}
	if pending, err := db.HasPendingOperation(database, independent.ID, db.OpUpdateQueuedJob); err != nil || pending {
		t.Fatalf("published independent intent was not cleared: %v, %v", pending, err)
	}
}

func TestEditTelemetryTagRewritesExactQueuedAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	job := recordPinnedInventoryJob(t, database, []string{"exp-7"})
	attempts := countJobAttempts(t, database, job.ID)
	host := installQueuedDescriptorHost(t, job)
	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("tag", "no-host-telemetry"); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := runEdit(cmd, []string{strconv.FormatInt(job.ID, 10)}); err != nil {
			t.Fatalf("runEdit telemetry tag: %v", err)
		}
	})
	desc := queuedDescriptor(t, host)
	if desc.RunID != *job.LatestRunID || desc.UpdateID <= 0 || !slices.Contains(desc.Tags, "no-host-telemetry") {
		t.Fatalf("telemetry tag update did not reach the exact queued attempt: %+v", desc)
	}
	ack, ok := host.state.AppliedUpdates[strconv.FormatInt(desc.UpdateID, 10)]
	if !ok || ack.JobID != job.ID || ack.RunID != *job.LatestRunID || ack.UpdateID != desc.UpdateID {
		t.Fatalf("exact queued edit acknowledgment = %+v, present=%v", ack, ok)
	}
	after := assertSameQueuedAttempt(t, database, job, attempts)
	if !slices.Contains(after.Tags, "no-host-telemetry") {
		t.Fatalf("database tags = %v, telemetry edit was lost", after.Tags)
	}
}

func TestTagCommandsRewriteTelemetryTagsOnExactQueuedAttempt(t *testing.T) {
	tests := []struct {
		name, operation, tag string
		initialTags          []string
		wantPresent          bool
	}{
		{name: "add host telemetry", operation: "add", tag: "host-telemetry", initialTags: []string{"exp-7"}, wantPresent: true},
		{name: "remove host telemetry override", operation: "remove", tag: "no-host-telemetry", initialTags: []string{"exp-7", "no-host-telemetry"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			useDirectTagWriter(t)
			forbidSourceSync(t)
			job := recordPinnedInventoryJob(t, database, tc.initialTags)
			attempts := countJobAttempts(t, database, job.ID)
			host := installQueuedDescriptorHost(t, job)
			args := []string{strconv.FormatInt(job.ID, 10), tc.tag}
			captureStdout(t, func() {
				var err error
				if tc.operation == "add" {
					err = runTagAdd(tagAddCmd, args)
				} else {
					err = runTagRemove(tagRemoveCmd, args)
				}
				if err != nil {
					t.Fatalf("tag command: %v", err)
				}
			})
			desc := queuedDescriptor(t, host)
			present := slices.Contains(desc.Tags, tc.tag)
			if present != tc.wantPresent || desc.RunID != *job.LatestRunID || desc.UpdateID <= 0 {
				t.Fatalf("tag command did not rewrite the exact queued attempt: desc=%+v present=%v", desc, present)
			}
			ack, ok := host.state.AppliedUpdates[strconv.FormatInt(desc.UpdateID, 10)]
			if !ok || ack.JobID != job.ID || ack.RunID != *job.LatestRunID || ack.UpdateID != desc.UpdateID {
				t.Fatalf("exact tag update acknowledgment = %+v, present=%v", ack, ok)
			}
			after := assertSameQueuedAttempt(t, database, job, attempts)
			if slices.Contains(after.Tags, tc.tag) != tc.wantPresent {
				t.Fatalf("database tag %q presence = %v, want %v", tc.tag, slices.Contains(after.Tags, tc.tag), tc.wantPresent)
			}
			if pending, err := db.HasPendingOperation(database, job.ID, db.OpUpdateQueuedJob); err != nil || pending {
				t.Fatalf("acknowledged tag edit intent remains pending: %v (%v)", pending, err)
			}
		})
	}
}

func TestTagDeferredUpdateReportsRunnerAcknowledgmentPending(t *testing.T) {
	database := db.SetupTestDB(t)
	useDirectTagWriter(t)
	forbidSourceSync(t)
	job := recordPinnedInventoryJob(t, database, []string{"exp-7"})
	host := installQueuedDescriptorHost(t, job)
	host.suppressAcknowledgment = true
	out := captureStdout(t, func() {
		if err := runTagAdd(tagAddCmd, []string{strconv.FormatInt(job.ID, 10), "host-telemetry"}); err != nil {
			t.Fatalf("tag add: %v", err)
		}
	})
	if !strings.Contains(out, "update published; awaiting runner acknowledgement") {
		t.Fatalf("output did not report actual deferral cause: %q", out)
	}
	if strings.Contains(out, "unreachable") {
		t.Fatalf("reachable runner was reported unreachable: %q", out)
	}
}
