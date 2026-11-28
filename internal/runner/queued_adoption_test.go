package runner

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/opsqueue"
)

func queuedAdoptionManifest(t *testing.T, digit string) *opsqueue.SourceManifest {
	t.Helper()
	rootHash := strings.Repeat(digit, 64)
	roots := []opsqueue.SourceRoot{{
		MountBasename: "fixture", Hash: rootHash,
		R2Key: "sources/v2/sha256/" + rootHash + ".tar.gz",
	}}
	hash, err := dataplane.SourceManifestSHA256(roots)
	if err != nil {
		t.Fatal(err)
	}
	return &opsqueue.SourceManifest{SHA256: hash, Roots: roots}
}

func appendQueuedAdoptionWire(t *testing.T, path string, job *opsqueue.CommandJob, base string) {
	t.Helper()
	data, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	fields["queued_update_held"] = json.RawMessage("true")
	command := map[string]any{
		"protocol_version": 4, "op": "adopt_queued_update",
		"expected_source_manifest_sha256": base, "job": fields,
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := json.NewEncoder(file).Encode(command); err != nil {
		t.Fatal(err)
	}
}

func queuedAdoptionFixture(t *testing.T) (*State, *CommandProcessor, *opsqueue.CommandJob) {
	t.Helper()
	dir := t.TempDir()
	state := NewState()
	state.AddPending(42)
	manifest := queuedAdoptionManifest(t, "a")
	job := &opsqueue.CommandJob{
		ID: 42, RunID: 99, UpdateID: 5, Dir: dir, Cmd: "printf old",
		SourceManifest: manifest, SourceSHA: manifest.SHA256,
		SourceR2Key: dataplane.SourceClosureReceiptV2(manifest.SHA256),
		Needs:       []string{"results/data:7"},
	}
	if err := writeJobFile(dir, job); err != nil {
		t.Fatal(err)
	}
	return state, NewCommandProcessor(filepath.Join(dir, "default.commands"), dir, dir), job
}

func TestQueuedSourceAdoptionRemainsHeldUntilMaterializedUpdate(t *testing.T) {
	state, processor, original := queuedAdoptionFixture(t)
	manifest := queuedAdoptionManifest(t, "b")
	update := *original
	update.UpdateID = 20
	update.Cmd = "printf repaired"
	update.SourceManifest = manifest
	update.SourceSHA = manifest.SHA256
	update.SourceR2Key = dataplane.SourceClosureReceiptV2(manifest.SHA256)
	appendQueuedAdoptionWire(t, processor.commandsFile, &update, original.SourceManifest.SHA256)
	if _, err := processor.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	current, err := ReadJobFile(processor.queueDir, 42)
	if err != nil {
		t.Fatal(err)
	}
	if current.RunID != 99 || current.UpdateID != 20 || current.SourceManifest.SHA256 != manifest.SHA256 || !slices.Equal(current.Needs, original.Needs) {
		t.Fatalf("queued metadata was not adopted on the exact preserved attempt: %+v", current)
	}
	if got := checkJobDependencies(current, processor.logDir); got.Result != DepWaiting {
		t.Fatalf("unresolved producer needs did not keep adopted metadata held: %+v", got)
	}
	appendCmd(t, processor.commandsFile, opsqueue.NewUpdateCommand(opsqueue.QueueEntry{
		JobID: 42, RunID: 99, Command: update.Cmd,
		SourceSHA256: update.SourceSHA, SourceR2Key: update.SourceR2Key, SourceManifest: manifest,
		Needs:         update.Needs,
		ArtifactNeeds: []opsqueue.ArtifactNeed{{Spec: update.Needs[0], Path: "results/data", R2Key: "jobs/7/runs/70/outputs/results/data"}},
	}, 20))
	if _, err := processor.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	current, err = ReadJobFile(processor.queueDir, 42)
	if err != nil {
		t.Fatal(err)
	}
	if current.Cmd != update.Cmd || current.UpdateID != 20 || current.SourceManifest.SHA256 != manifest.SHA256 || checkJobDependencies(current, processor.logDir).Result != DepOK {
		t.Fatalf("materialized update did not release the matching held generation: %+v", current)
	}
	appendQueuedAdoptionWire(t, processor.commandsFile, &update, manifest.SHA256)
	appendQueuedAdoptionWire(t, processor.commandsFile, original, manifest.SHA256)
	appendCmd(t, processor.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: original})
	if _, err := processor.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	current, err = ReadJobFile(processor.queueDir, 42)
	if err != nil {
		t.Fatal(err)
	}
	if current.Cmd != update.Cmd || current.UpdateID != 20 || checkJobDependencies(current, processor.logDir).Result != DepOK || !slices.Equal(state.Pending, []int64{42}) {
		t.Fatalf("delayed source intent rolled back or re-held the ready generation: %+v pending=%v", current, state.Pending)
	}
}

func TestQueuedSourceAdoptionRequiresExactUnstartedBase(t *testing.T) {
	for _, name := range []string{"missing base", "wrong base", "wrong attempt", "running", "preparing", "finished"} {
		t.Run(name, func(t *testing.T) {
			state, processor, original := queuedAdoptionFixture(t)
			before, err := os.ReadFile(filepath.Join(processor.queueDir, "job-42.json"))
			if err != nil {
				t.Fatal(err)
			}
			update := *original
			update.UpdateID = 20
			update.SourceManifest = queuedAdoptionManifest(t, "b")
			update.SourceSHA = update.SourceManifest.SHA256
			update.SourceR2Key = dataplane.SourceClosureReceiptV2(update.SourceManifest.SHA256)
			base := original.SourceManifest.SHA256
			switch name {
			case "missing base":
				base = ""
			case "wrong base":
				base = strings.Repeat("c", 64)
			case "wrong attempt":
				update.RunID++
			case "running":
				state.AddRunning("42", RunningJobState{RunID: 99, StartedAt: 1})
			case "preparing":
				state.Preparing["42"] = PreparingJobState{RunID: 99}
			case "finished":
				state.Finished["42"] = FinishedJobState{RunID: 99, ExitCode: 0, FinishedAt: 1}
			}
			appendQueuedAdoptionWire(t, processor.commandsFile, &update, base)
			if _, err := processor.ProcessCommands(state); err != nil {
				t.Fatal(err)
			}
			after, err := os.ReadFile(filepath.Join(processor.queueDir, "job-42.json"))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(before, after) {
				t.Fatalf("ineligible queued source adoption changed the descriptor: %s", after)
			}
		})
	}
}

func TestHeldQueuedUpdateCannotReuseOldSatisfiedNeeds(t *testing.T) {
	job := opsqueue.CommandJob{ID: 42, RunID: 99, Needs: []string{"results/data:7"}, ArtifactNeeds: []opsqueue.ArtifactNeed{{Spec: "results/data:7", Path: "results/data", R2Key: "old/object"}}}
	data, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	fields["queued_update_held"] = json.RawMessage("true")
	data, err = json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	var held opsqueue.CommandJob
	if err := json.Unmarshal(data, &held); err != nil {
		t.Fatal(err)
	}
	if got := checkJobDependencies(&held, t.TempDir()); got.Result != DepWaiting {
		t.Fatalf("held desired metadata reused old stageable producer bindings: %+v", got)
	}
	if got := checkJobDependencies(&job, t.TempDir()); got.Result != DepOK {
		t.Fatalf("ready legacy producer binding positive control failed: %+v", got)
	}
}

func TestHeldQueuedAdoptionCannotPrepareOrLaunch(t *testing.T) {
	r, _ := initTestRunner(t)
	manifest := queuedAdoptionManifest(t, "a")
	job := &opsqueue.CommandJob{
		ID: 42, RunID: 99, UpdateID: 5, Dir: t.TempDir(), Cmd: "touch must-not-run",
		SourceManifest: manifest, SourceSHA: manifest.SHA256,
		SourceR2Key:      dataplane.SourceClosureReceiptV2(manifest.SHA256),
		Needs:            []string{"results/data:7"},
		ArtifactNeeds:    []opsqueue.ArtifactNeed{{Spec: "results/data:7", Path: "results/data", R2Key: "old/producer/outputs/results/data"}},
		QueuedUpdateHeld: true,
	}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatal(err)
	}
	r.state.AddPending(42)
	r.tryStartNextJob()
	if !slices.Contains(r.state.PendingSnapshot(), int64(42)) {
		t.Fatal("held physical attempt was removed from the queue")
	}
	if _, ok := r.preparations[42]; ok {
		t.Fatal("held queued metadata began input preparation")
	}
	if _, ok := r.state.Running["42"]; ok {
		t.Fatal("held queued metadata reserved execution")
	}
	if _, ok := r.state.Rejected["42"]; ok {
		t.Fatal("held queued metadata reached source admission instead of waiting")
	}
	if _, err := os.Stat(filepath.Join(job.Dir, "must-not-run")); !os.IsNotExist(err) {
		t.Fatalf("held command executed or its execution could not be ruled out: %v", err)
	}

	job.QueuedUpdateHeld = false
	if err := persistJobFile(filepath.Join(r.queueDir, "job-42.json"), job); err != nil {
		t.Fatal(err)
	}
	r.tryStartNextJob()
	rejected, ok := r.state.Rejected["42"]
	if !ok || rejected.RunID != 99 {
		t.Fatalf("unheld positive control did not reach pinned-source admission: %+v", rejected)
	}
}
