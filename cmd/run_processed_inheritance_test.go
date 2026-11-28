package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
)

// Regression tests for wb293: `weft run --from` copied the source job's tags
// verbatim, so the reserved processed tag — a result-lifecycle marker on the
// source — traveled into the newly queued job. The copy had no result, but it
// silently disappeared from unprocessed-result filters. The tests below drive
// the real runRun submission path against an isolated database and fixture
// directory, and assert what `weft job list --unprocessed` /
// `--processed` report through the shared db tag filters.

// stubQueuedSubmissionWiring keeps the real runRun submission path offline:
// jobs record through the local SQLite writer and no daemon lifecycle runs,
// matching the harness used by the retry-inputs and attribute submission
// tests. The --from tag handling under test stays live end to end.
func stubQueuedSubmissionWiring(t *testing.T) {
	t.Helper()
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
}

// submitRunJob submits through runRun and lists every job the isolated test
// database holds afterwards.
func submitRunJob(t *testing.T, command string) []*db.Job {
	t.Helper()
	cmd := newRunTestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	if err := runRun(cmd, []string{command}); err != nil {
		t.Fatalf("runRun %q: %v\noutput:\n%s", command, err, out.String())
	}
	return listAllTestJobs(t)
}

func listAllTestJobs(t *testing.T) []*db.Job {
	t.Helper()
	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func jobByCommand(t *testing.T, jobs []*db.Job, command string) *db.Job {
	t.Helper()
	var found *db.Job
	for _, job := range jobs {
		if job.Command == command {
			if found != nil {
				t.Fatalf("two jobs share command %q", command)
			}
			found = job
		}
	}
	if found == nil {
		t.Fatalf("no job with command %q among %d jobs", command, len(jobs))
	}
	return found
}

// markTestJobProcessed marks a job processed through the same supported
// mutation the `weft job mark-processed` command performs.
func markTestJobProcessed(t *testing.T, jobID int64) {
	t.Helper()
	database, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := db.AddJobTag(database, jobID, db.ProcessedTag); err != nil {
		t.Fatalf("mark job %d processed: %v", jobID, err)
	}
}

// wb293SourceJob submits the shared source fixture: a queued job carrying
// normal experiment and scheduler tags, then marked processed.
func wb293SourceJob(t *testing.T, fixtureDir string) *db.Job {
	t.Helper()
	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDir = fixtureDir
	runDescription = "wb293 source"
	runTags = []string{db.TagBenchmark, "pilot", "EXP-565"}
	source := jobByCommand(t, submitRunJob(t, "python eval.py --base"), "python eval.py --base")
	for _, tag := range []string{db.TagBenchmark, "pilot", "EXP-565"} {
		if !source.HasTag(tag) {
			t.Fatalf("source job tags = %v, want %q among them", source.Tags, tag)
		}
	}
	if source.HasTag(db.ProcessedTag) {
		t.Fatalf("freshly submitted source job already carries %q: %v", db.ProcessedTag, source.Tags)
	}
	markTestJobProcessed(t, source.ID)
	return source
}

func TestRunFromKeepsNewJobUnprocessed(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	stubQueuedSubmissionWiring(t)

	fixture := t.TempDir()
	source := wb293SourceJob(t, fixture)

	// `weft run --from <source>` with a new command and no --tag queues a new
	// job that copies the source's submission settings.
	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDir = fixture
	runFromRaw = strconv.FormatInt(source.ID, 10)
	jobs := submitRunJob(t, "python eval.py --next")
	if len(jobs) != 2 {
		t.Fatalf("--from submission left %d jobs, want the source plus one copy: %+v", len(jobs), jobs)
	}
	copied := jobByCommand(t, jobs, "python eval.py --next")
	if copied.ID == source.ID {
		t.Fatalf("--from mutated source job %d instead of queueing a new one", source.ID)
	}
	if copied.Status != db.StatusQueued {
		t.Fatalf("copied job status = %q, want queued", copied.Status)
	}

	// The reported defect: the copy inherited processed and vanished from the
	// unprocessed-result filters before any result existed.
	if copied.HasTag(db.ProcessedTag) {
		t.Fatalf("wb293: --from inherited the source's %q tag into a new job: %v", db.ProcessedTag, copied.Tags)
	}
	for _, tag := range []string{db.TagBenchmark, "pilot", "EXP-565"} {
		if !copied.HasTag(tag) {
			t.Fatalf("wb293 fix dropped inherited tag %q: copied=%v source=%v", tag, copied.Tags, source.Tags)
		}
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	unprocessed, err := db.ListUnprocessedJobs(readDB)
	if err != nil {
		t.Fatal(err)
	}
	if !containsJobID(unprocessed, copied.ID) {
		t.Fatalf("wb293: new job %d is missing from the unprocessed view; tags=%v", copied.ID, copied.Tags)
	}
	if containsJobID(unprocessed, source.ID) {
		t.Fatalf("processed source job %d appears in the unprocessed view", source.ID)
	}
	processedOnly, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "processed")
	if err != nil {
		t.Fatal(err)
	}
	if !containsJobID(processedOnly, source.ID) {
		t.Fatalf("source job %d missing from the processed filter view", source.ID)
	}
	if containsJobID(processedOnly, copied.ID) {
		t.Fatalf("wb293: new job %d appears under the processed filter before any result exists: tags=%v", copied.ID, copied.Tags)
	}

	// The source job's processed state and its own tags are untouched.
	after, err := db.GetJobByID(readDB, source.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !after.HasTag(db.ProcessedTag) {
		t.Fatalf("source job %d lost the %q tag: %v", source.ID, db.ProcessedTag, after.Tags)
	}
	for _, tag := range []string{db.TagBenchmark, "pilot", "EXP-565"} {
		if !after.HasTag(tag) {
			t.Fatalf("source job %d lost tag %q: %v", source.ID, tag, after.Tags)
		}
	}
}

// An explicit --tag list on the --from submission replaces the inherited set
// entirely, and an explicit processed value stays intentional: the copy is a
// new job the caller deliberately marked.
func TestRunFromExplicitProcessedTagKeepsCallerIntent(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	stubQueuedSubmissionWiring(t)

	fixture := t.TempDir()
	source := wb293SourceJob(t, fixture)

	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDir = fixture
	runFromRaw = strconv.FormatInt(source.ID, 10)
	runTags = []string{db.ProcessedTag}
	jobs := submitRunJob(t, "python eval.py --explicit")
	copied := jobByCommand(t, jobs, "python eval.py --explicit")
	if !copied.HasTag(db.ProcessedTag) {
		t.Fatalf("explicit --tag processed lost on --from copy: tags=%v", copied.Tags)
	}
	if copied.HasTag(db.TagBenchmark) || copied.HasTag("pilot") || copied.HasTag("EXP-565") {
		t.Fatalf("explicit --tag list leaked inherited source tags: %v", copied.Tags)
	}
	if copied.ID == source.ID {
		t.Fatalf("--from mutated source job %d instead of queueing a new one", source.ID)
	}
}

// A source job without the processed tag keeps inheriting its complete tag
// set: the wb293 fix removes only the reserved processed tag from the
// inheritance path, never scheduler or experiment tags.
func TestRunFromSourceWithoutProcessedInheritsAllTags(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	stubQueuedSubmissionWiring(t)

	fixture := t.TempDir()
	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDir = fixture
	runTags = []string{db.TagBenchmark, "pilot", "EXP-565"}
	source := jobByCommand(t, submitRunJob(t, "python eval.py --base"), "python eval.py --base")
	if source.HasTag(db.ProcessedTag) {
		t.Fatalf("source fixture unexpectedly carries %q", db.ProcessedTag)
	}

	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDir = fixture
	runFromRaw = strconv.FormatInt(source.ID, 10)
	jobs := submitRunJob(t, "python eval.py --next")
	copied := jobByCommand(t, jobs, "python eval.py --next")

	if copied.HasTag(db.ProcessedTag) {
		t.Fatalf("copy of an unprocessed source gained %q: %v", db.ProcessedTag, copied.Tags)
	}
	if !slices.Equal(db.DisplayTags(copied.Tags), db.DisplayTags(source.Tags)) {
		t.Fatalf("copy tags = %v, want the source's tags unchanged: %v", copied.Tags, source.Tags)
	}
	if copied.Status != db.StatusQueued {
		t.Fatalf("copied job status = %q, want queued", copied.Status)
	}
}

func TestRunFromPreflightUsesInheritedNeeds(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	stubQueuedSubmissionWiring(t)

	fixture := t.TempDir()
	if err := os.WriteFile(filepath.Join(fixture, ".gitignore"), []byte("output/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dataPath := filepath.Join(fixture, "output", "data.csv")
	if err := os.MkdirAll(filepath.Dir(dataPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dataPath, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}

	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDir = fixture
	runNoAutoInputs = true
	runProduces = []string{"output/data.csv"}
	producer := jobByCommand(t, submitRunJob(t, "echo producer"), "echo producer")

	need := "output/data.csv:" + strconv.FormatInt(producer.ID, 10)
	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDir = fixture
	runNoAutoInputs = true
	runNeeds = []string{need}
	source := jobByCommand(t, submitRunJob(t, "echo source"), "echo source")

	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDir = fixture
	runNoAutoInputs = true
	runFromRaw = strconv.FormatInt(source.ID, 10)
	copied := jobByCommand(t, submitRunJob(t, "cat output/data.csv"), "cat output/data.csv")
	if !slices.Contains(copied.Needs, need) {
		t.Fatalf("copied needs = %v, want inherited %q", copied.Needs, need)
	}
}
