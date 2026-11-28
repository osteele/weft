package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/secrets"
)

// dependencyQueueTestDB seeds an isolated ledger holding the dependency
// producer job dependencyID on host-alpha.
func dependencyQueueTestDB(t *testing.T, dependencyID int64) *sql.DB {
	t.Helper()
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, dependencyID, "host-alpha", "/tmp/dependency", "true", "", ""); err != nil {
		t.Fatal(err)
	}
	return database
}

// runDependencySubmission drives `weft run` with --after or --after-any
// pointed at afterID. host and tags select the admission route: the queued
// route pins host-alpha, the unplaced route omits the host and tags the job
// rental so placement records the dependent without a host.
func runDependencySubmission(t *testing.T, key, afterFlag string, afterID int64, host string, tags []string) (string, error) {
	t.Helper()
	inventory.UseTestHosts(t)
	resetRunGlobals(t)
	runDir = t.TempDir()
	runHost = host
	runTags = tags
	runNoSync = true
	previousKey, previousJSON := runIdempotencyKey, runJSON
	t.Cleanup(func() { runIdempotencyKey, runJSON = previousKey, previousJSON })
	runIdempotencyKey = key
	switch afterFlag {
	case "after-any":
		runAfterAnyRaw = []string{strconv.FormatInt(afterID, 10)}
	default:
		runAfterRaw = []string{strconv.FormatInt(afterID, 10)}
	}
	previousProbe := validateRentalJobImageFunc
	validateRentalJobImageFunc = func(context.Context, *config.Config, string, string) error { return nil }
	t.Cleanup(func() { validateRentalJobImageFunc = previousProbe })

	command := newRunTestCommand()
	var out bytes.Buffer
	command.SetOut(&out)
	command.SetErr(&out)
	err := runRun(command, []string{"python train.py"})
	return out.String(), err
}

// runDependencyQueueSubmission drives `weft run --host host-alpha --no-sync
// --idempotency-key KEY` with --after or --after-any pointed at afterID, and
// returns the command's captured output plus runRun's error.
func runDependencyQueueSubmission(t *testing.T, key, afterFlag string, afterID int64) (string, error) {
	t.Helper()
	return runDependencySubmission(t, key, afterFlag, afterID, "host-alpha", nil)
}

// runUnplacedDependencySubmission drives `weft run --tag rental --after`
// (or --after-any) with no --host, so placement records the dependent as
// unplaced, and returns the captured output plus runRun's error.
func runUnplacedDependencySubmission(t *testing.T, key, afterFlag string, afterID int64) (string, error) {
	t.Helper()
	return runDependencySubmission(t, key, afterFlag, afterID, "", []string{db.TagRental})
}

func runDependencySubmissionWithEnvCredential(t *testing.T, key, credential string) (string, error) {
	t.Helper()
	inventory.UseTestHosts(t)
	resetRunGlobals(t)
	runDir = t.TempDir()
	runHost = "host-alpha"
	runNoSync = true
	runHFTokenFrom = "env:WEFT_DIAGNOSTIC_DUMMY"
	runIdempotencyKey = key
	runAfterRaw = []string{"123"}
	t.Setenv("WEFT_DIAGNOSTIC_DUMMY", credential)
	previousProbe := validateRentalJobImageFunc
	validateRentalJobImageFunc = func(context.Context, *config.Config, string, string) error { return nil }
	t.Cleanup(func() { validateRentalJobImageFunc = previousProbe })

	command := newRunTestCommand()
	var out bytes.Buffer
	command.SetOut(&out)
	command.SetErr(&out)
	err := runRun(command, []string{"python train.py"})
	return out.String(), err
}

// keyedDependencyJob reads the job bound to idempotencySubmitToken(key), its
// dep spec, and its attempt count.
func keyedDependencyJob(t *testing.T, database *sql.DB, key string) (int64, string, int) {
	t.Helper()
	var (
		jobID    int64
		depSpec  sql.NullString
		attempts int
	)
	if err := database.QueryRow(`SELECT id, dep_spec FROM jobs WHERE submit_token = ?`, idempotencySubmitToken(key)).Scan(&jobID, &depSpec); err != nil {
		t.Fatalf("read keyed dependency job: %v", err)
	}
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	return jobID, depSpec.String, attempts
}

func countJobs(t *testing.T, database *sql.DB) int {
	t.Helper()
	var jobs int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&jobs); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	return jobs
}

// TestRunDependencyQueueDeduplicatesByIdempotencyKey: a dependency-queued
// `weft run --after` records the caller's key, so `weft job lookup` finds it
// and a resubmission under the same key returns the recorded job instead of
// queueing a duplicate. --after keeps its succeeds semantics.
func TestRunDependencyQueueDeduplicatesByIdempotencyKey(t *testing.T) {
	database := dependencyQueueTestDB(t, 123)
	database.Close()

	if _, err := runDependencyQueueSubmission(t, "dep-key", "after", 123); err != nil {
		t.Fatalf("first dependency submission: %v", err)
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	jobID, depSpec, attempts := keyedDependencyJob(t, readDB, "dep-key")
	if depSpec != "123" {
		t.Fatalf("dep_spec = %q, want 123 (wait for success)", depSpec)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want the single recorded attempt", attempts)
	}
	lookup, _, err := runLookup(t, "dep-key")
	if err != nil {
		t.Fatalf("lookup after dependency submission: %v", err)
	}
	if !lookup.Found || lookup.Fenced || lookup.Receipt == nil || lookup.Receipt.JobID != ids.FormatJobID(jobID) {
		t.Fatalf("lookup = %+v, want the receipt for job %d", lookup, jobID)
	}
	if jobs := countJobs(t, readDB); jobs != 2 {
		t.Fatalf("jobs after first submission = %d, want producer plus dependent", jobs)
	}
	readDB.Close()

	out, err := runDependencyQueueSubmission(t, "dep-key", "after", 123)
	if err != nil {
		t.Fatalf("resubmission under the same key: %v\n%s", err, out)
	}

	readDB, err = db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	gotID, _, gotAttempts := keyedDependencyJob(t, readDB, "dep-key")
	if gotID != jobID || gotAttempts != attempts {
		t.Fatalf("resubmission bound job %d with %d attempts, want job %d with %d", gotID, gotAttempts, jobID, attempts)
	}
	if jobs := countJobs(t, readDB); jobs != 2 {
		t.Fatalf("jobs after resubmission = %d, want no duplicate", jobs)
	}
}

// TestRunDependencyQueueAfterAnyWaitsForCompletion: the same idempotency
// contract holds for --after-any, which keeps its completion (allow-failure)
// semantics.
func TestRunDependencyQueueAfterAnyWaitsForCompletion(t *testing.T) {
	database := dependencyQueueTestDB(t, 123)
	database.Close()

	out, err := runDependencyQueueSubmission(t, "dep-any-key", "after-any", 123)
	if err != nil {
		t.Fatalf("dependency submission: %v\n%s", err, out)
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	_, depSpec, attempts := keyedDependencyJob(t, readDB, "dep-any-key")
	if depSpec != "123:any" {
		t.Fatalf("dep_spec = %q, want 123:any (wait for completion)", depSpec)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want the single recorded attempt", attempts)
	}
	lookup, _, err := runLookup(t, "dep-any-key")
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if !lookup.Found || lookup.Fenced {
		t.Fatalf("lookup = %+v, want found without a fence", lookup)
	}
}

// TestRunDependencyQueueRejectsFencedIdempotencyKey: a fenced key must not be
// able to create a dependency job.
func TestRunDependencyQueueRejectsFencedIdempotencyKey(t *testing.T) {
	database := dependencyQueueTestDB(t, 123)
	const key = "fenced-dep-key"
	if _, found, err := db.FenceSubmitToken(database, idempotencySubmitToken(key), time.Now()); err != nil || found {
		t.Fatalf("FenceSubmitToken = found %t, err %v", found, err)
	}
	database.Close()

	out, err := runDependencyQueueSubmission(t, key, "after", 123)
	if !errors.Is(err, db.ErrSubmitTokenFenced) {
		t.Fatalf("fenced dependency submission error = %v, want ErrSubmitTokenFenced\n%s", err, out)
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	if jobs := countJobs(t, readDB); jobs != 1 {
		t.Fatalf("jobs after fenced submission = %d, want only the producer", jobs)
	}
	if _, found, err := db.FindJobIDBySubmitToken(readDB, idempotencySubmitToken(key)); err != nil || found {
		t.Fatalf("fenced key bound a dependency job: found %t, err %v", found, err)
	}
}

// TestQueueJobSubmitTokenDeduplicatesDependencyAdmission pins the admission
// boundary itself: two dependency admissions under one submit token record one
// job with one attempt and the original dependency semantics.
func TestQueueJobSubmitTokenDeduplicatesDependencyAdmission(t *testing.T) {
	database := db.SetupTestDB(t)
	opts := queueJobOptions{
		Host:         "host-alpha",
		WorkingDir:   t.TempDir(),
		Command:      "true",
		Dependencies: []queueDependency{{JobID: 41}},
		SubmitToken:  idempotencySubmitToken("queue-dep-dedup"),
	}
	first, err := queueJob(database, opts)
	if err != nil {
		t.Fatalf("first admission: %v", err)
	}
	second, err := queueJob(database, opts)
	if err != nil {
		t.Fatalf("repeat admission: %v", err)
	}
	if second.JobID != first.JobID {
		t.Fatalf("repeat admission returned job %d, want the recorded job %d", second.JobID, first.JobID)
	}
	var tokenJobs int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE submit_token = ?`, opts.SubmitToken).Scan(&tokenJobs); err != nil {
		t.Fatal(err)
	}
	if tokenJobs != 1 {
		t.Fatalf("jobs bound to the token = %d, want 1", tokenJobs)
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, first.JobID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
	var depSpec string
	if err := database.QueryRow(`SELECT dep_spec FROM jobs WHERE id = ?`, first.JobID).Scan(&depSpec); err != nil {
		t.Fatal(err)
	}
	if depSpec != "41" {
		t.Fatalf("dep_spec = %q, want 41", depSpec)
	}
}

// TestQueueJobSubmitTokenRefusesFencedToken: a dependency admission carrying a
// fenced token is refused at the record and creates nothing.
func TestQueueJobSubmitTokenRefusesFencedToken(t *testing.T) {
	database := db.SetupTestDB(t)
	const token = "external:queue-dep-fenced"
	if _, found, err := db.FenceSubmitToken(database, token, time.Now()); err != nil || found {
		t.Fatalf("FenceSubmitToken = found %t, err %v", found, err)
	}
	_, err := queueJob(database, queueJobOptions{
		Host:         "host-alpha",
		WorkingDir:   t.TempDir(),
		Command:      "true",
		Dependencies: []queueDependency{{JobID: 7}},
		SubmitToken:  token,
	})
	if !errors.Is(err, db.ErrSubmitTokenFenced) {
		t.Fatalf("fenced dependency admission error = %v, want ErrSubmitTokenFenced", err)
	}
	if jobs := countJobs(t, database); jobs != 0 {
		t.Fatalf("jobs recorded = %d, want 0", jobs)
	}
}

// TestQueueJobDependencyAdmissionStaysFencedAfterHolderDeletion: fencing an
// existing holder reserves the key for that job alone; once the reported job
// is deleted the key stays fenced, and a later dependency admission under it
// is refused.
func TestQueueJobDependencyAdmissionStaysFencedAfterHolderDeletion(t *testing.T) {
	database := db.SetupTestDB(t)
	const token = "external:queue-dep-holder"
	opts := queueJobOptions{
		Host:         "host-alpha",
		WorkingDir:   t.TempDir(),
		Command:      "true",
		Dependencies: []queueDependency{{JobID: 5}},
		SubmitToken:  token,
	}
	first, err := queueJob(database, opts)
	if err != nil {
		t.Fatalf("holder admission: %v", err)
	}
	if holderID, found, err := db.FenceSubmitToken(database, token, time.Now()); err != nil || !found || holderID != first.JobID {
		t.Fatalf("FenceSubmitToken = (%d,%t,%v), want (%d,true,nil)", holderID, found, err, first.JobID)
	}
	if err := db.DeleteQueuedJobIfNeverStarted(database, first.JobID); err != nil {
		t.Fatal(err)
	}

	if _, err := queueJob(database, opts); !errors.Is(err, db.ErrSubmitTokenFenced) {
		t.Fatalf("admission after the reported job was deleted: err = %v, want ErrSubmitTokenFenced", err)
	}
	state, err := db.LookupSubmitTokenState(database, token)
	if err != nil {
		t.Fatal(err)
	}
	if state.Found || !state.Fenced {
		t.Fatalf("state after holder deletion = %+v, want fenced with no holder", state)
	}
}

// submittedJobIDs returns the distinct wj-formatted job identities named on a
// submission's stdout, in order of first appearance.
func submittedJobIDs(out string) []string {
	var found []string
	seen := map[string]bool{}
	for _, id := range jobIDMentionPattern.FindAllString(out, -1) {
		if !seen[id] {
			seen[id] = true
			found = append(found, id)
		}
	}
	return found
}

var jobIDMentionPattern = regexp.MustCompile(`wj[0-9]+`)

// recordedDependentJob reads the dependent recorded by an unplaced submission:
// the single ledger row besides the producer (job 123).
func recordedDependentJob(t *testing.T, database *sql.DB) (int64, string) {
	t.Helper()
	var (
		jobID   int64
		depSpec sql.NullString
	)
	if err := database.QueryRow(`SELECT id, dep_spec FROM jobs WHERE id <> 123`).Scan(&jobID, &depSpec); err != nil {
		t.Fatalf("read recorded dependent: %v", err)
	}
	return jobID, depSpec.String
}

// TestRunUnplacedDependencySubmissionReturnsCreatedJobID (wb297): a successful
// `weft run --after` that records an unplaced dependent names the created job
// on stdout, and that identity corresponds to exactly one created job with
// the requested dependency semantics.
func TestRunUnplacedDependencySubmissionReturnsCreatedJobID(t *testing.T) {
	for _, tt := range []struct {
		name, afterFlag, wantDepSpec string
	}{
		{"after waits for success", "after", "123"},
		{"after-any waits for completion", "after-any", "123:any"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			database := dependencyQueueTestDB(t, 123)
			database.Close()

			out, err := runUnplacedDependencySubmission(t, "", tt.afterFlag, 123)
			if err != nil {
				t.Fatalf("unplaced dependency submission: %v\n%s", err, out)
			}

			readDB, err := db.Open()
			if err != nil {
				t.Fatal(err)
			}
			defer readDB.Close()
			if jobs := countJobs(t, readDB); jobs != 2 {
				t.Fatalf("jobs after submission = %d, want producer plus exactly one dependent", jobs)
			}
			dependentID, depSpec := recordedDependentJob(t, readDB)
			if depSpec != tt.wantDepSpec {
				t.Fatalf("dep_spec = %q, want %q", depSpec, tt.wantDepSpec)
			}
			want := ids.FormatJobID(dependentID)
			if got := submittedJobIDs(out); len(got) != 1 || got[0] != want {
				t.Fatalf("submission named %v on stdout, want exactly the created job %s\noutput:\n%s", got, want, out)
			}
		})
	}
}

// TestRunUnplacedDependencyResubmissionReturnsSameJob: the unplaced route
// keeps the keyed idempotency contract, and both the first receipt and the
// deduplicated resubmission name the one recorded job instead of creating a
// duplicate.
func TestRunUnplacedDependencyResubmissionReturnsSameJob(t *testing.T) {
	database := dependencyQueueTestDB(t, 123)
	database.Close()

	const key = "unplaced-dep-receipt"
	first, err := runUnplacedDependencySubmission(t, key, "after", 123)
	if err != nil {
		t.Fatalf("first unplaced dependency submission: %v\n%s", err, first)
	}
	second, err := runUnplacedDependencySubmission(t, key, "after", 123)
	if err != nil {
		t.Fatalf("resubmission under the same key: %v\n%s", err, second)
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	if jobs := countJobs(t, readDB); jobs != 2 {
		t.Fatalf("jobs after resubmission = %d, want no duplicate", jobs)
	}
	jobID, _, attempts := keyedDependencyJob(t, readDB, key)
	if attempts != 0 {
		t.Fatalf("unplaced submission created %d attempts before placement", attempts)
	}
	want := ids.FormatJobID(jobID)
	for name, out := range map[string]string{"first": first, "resubmission": second} {
		if got := submittedJobIDs(out); len(got) != 1 || got[0] != want {
			t.Fatalf("%s submission named %v on stdout, want exactly the recorded job %s\noutput:\n%s", name, got, want, out)
		}
	}
}

func TestRunDependencyDedupRestoresPriorEnvSecret(t *testing.T) {
	database := dependencyQueueTestDB(t, 123)
	database.Close()
	useCommandSecretStore(t)
	if err := secrets.Set("hf", "initial"); err != nil {
		t.Fatalf("seed hf: %v", err)
	}

	const key = "dependency-env-secret-dedup"
	first, err := runDependencySubmissionWithEnvCredential(t, key, "first-credential")
	if err != nil {
		t.Fatalf("first dependency submission: %v\n%s", err, first)
	}
	if got, err := secrets.Get("hf"); err != nil || got != "first-credential" {
		t.Fatalf("hf after first admission = %q, %v; want first credential", got, err)
	}

	second, err := runDependencySubmissionWithEnvCredential(t, key, "second-credential")
	if err != nil {
		t.Fatalf("deduplicated dependency submission: %v\n%s", err, second)
	}
	if got, err := secrets.Get("hf"); err != nil || got != "first-credential" {
		t.Fatalf("hf after deduplicated submission = %q, %v; want prior admitted value", got, err)
	}
}
