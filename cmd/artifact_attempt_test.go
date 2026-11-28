package cmd

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/spf13/cobra"
)

// attemptScenario builds the wb331 shape deterministically: attempt #1
// completed and cached old bytes; attempt #2 (the current canonical attempt)
// failed as a whole, yet its declared output published ready with fresh bytes
// under its own per-run R2 prefix. Per-file readiness is independent of the
// later global drain failure.
type attemptScenario struct {
	database *sql.DB
	job      *db.Job
	run1     int64
	run2     int64
	rel      string
	oldBody  []byte
	newBody  []byte
	oldKey   string
	newKey   string
	store    *fakeCloudArtifactStore
}

func seedAttemptScenario(t *testing.T, withPublication bool) *attemptScenario {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, run1 := setupCompletedCacheJob(t)

	// Attempt #2 is the current canonical attempt and it failed overall.
	run2, err := db.CreateAttempt(database, job.ID, "", nil, db.StatusFailed)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	job, err = db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job == nil || job.LatestRunID == nil || *job.LatestRunID != run2 {
		t.Fatalf("retry attempt is not the current canonical attempt: %+v", job)
	}

	const rel = "output/measurements.json"
	oldBody := []byte(`{"attempt":1,"partial":true}`)
	newBody := []byte(`{"attempt":2,"bytes":"payload"}`)
	oldKey := r2keys.JobAttemptOutputsPrefix(job.ID, run1) + rel
	newKey := r2keys.JobAttemptOutputsPrefix(job.ID, run2) + rel

	// The superseded attempt's bytes are resident in the client cache with
	// correct recorded identity, freshly fetched after job end.
	source := filepath.Join(t.TempDir(), "measurements.json")
	if err := os.WriteFile(source, oldBody, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, run1, rel, source); err != nil {
		t.Fatal(err)
	}
	entry, err := db.FindArtifactByNameOrPath(database, job.ID, rel)
	if err != nil {
		t.Fatal(err)
	}
	if job.EndTime == nil {
		t.Fatal("fixture requires a terminal current attempt")
	}
	entry.CreatedAt = *job.EndTime + 60
	if err := db.UpsertArtifactExact(database, *entry); err != nil {
		t.Fatal(err)
	}

	if withPublication {
		now := time.Now().Unix()
		if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
			AttemptID: run2, JobID: job.ID, Sequence: now, ObservedAt: now,
			ExecutionState:         db.PublicationExecutionComplete,
			RequiredArtifactsState: db.PublicationStateReady,
			DrainState:             db.PublicationStateFailed, // global drain failed later
			Artifacts: []db.AttemptPublicationArtifact{{
				Name: rel, Path: rel, State: db.PublicationStateReady,
				PayloadKey: newKey, Sequence: now,
			}},
		}); err != nil {
			t.Fatalf("seed publication: %v", err)
		}
	}

	// The current attempt's object only exists when it actually published;
	// without the publication there is no run-2 backing anywhere, which is
	// what the refusal test exercises.
	objects := map[string][]byte{oldKey: oldBody}
	if withPublication {
		objects[newKey] = newBody
	}
	store := &fakeCloudArtifactStore{objects: objects}
	previous := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = previous })

	return &attemptScenario{
		database: database, job: job, run1: run1, run2: run2, rel: rel,
		oldBody: oldBody, newBody: newBody, oldKey: oldKey, newKey: newKey,
		store: store,
	}
}

// deliverScenarioToken runs one unqualified or fenced retrieval against the
// scenario and, on success, asserts the destination holds exactly the bytes
// the fence selected (attempt #1's bytes for run1, otherwise attempt #2's).
func deliverScenarioToken(t *testing.T, scenario *attemptScenario, fence artifactAttemptFence, token string) error {
	t.Helper()
	dest := filepath.Join(t.TempDir(), "retrieved.json")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })
	cmd := &cobra.Command{}
	if fence.runID > 0 {
		cmd.SetContext(withArtifactAttemptFence(nil, fence))
	}
	err := deliverArtifactToken(cmd, scenario.database, scenario.job.ID, scenario.job, token, false, false)
	if err != nil {
		return err
	}
	got, readErr := os.ReadFile(dest)
	if readErr != nil {
		t.Fatalf("destination was not written: %v", readErr)
	}
	want := scenario.newBody
	if fence.runID == scenario.run1 {
		want = scenario.oldBody
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("retrieved %q, want %q", got, want)
	}
	return nil
}

// The wb331 regression: an old cache row fetched after job end must not beat
// the current canonical attempt's ready publication merely because it was
// found first. Per-file readiness survives the later global drain failure,
// and the attempt itself failed overall — artifact reads are not
// successful-producer admission, so the ready file stays retrievable.
func TestDefaultRetrievalPrefersCurrentAttemptReadyPublicationOverFreshOldCache(t *testing.T) {
	scenario := seedAttemptScenario(t, true)

	if err := deliverScenarioToken(t, scenario, artifactAttemptFence{}, scenario.rel); err != nil {
		t.Fatalf("unqualified get with ready current-attempt publication: %v", err)
	}
	// The explicit selection of the same current attempt agrees.
	if err := deliverScenarioToken(t, scenario, artifactAttemptFence{number: 2, runID: scenario.run2}, scenario.rel); err != nil {
		t.Fatalf("explicit current-attempt get: %v", err)
	}
}

// Explicit selection is a strict fence: --attempt on the older attempt
// retrieves exactly that attempt's own bytes even though the current attempt
// has newer bytes for the same path.
func TestExplicitAttemptSelectionYieldsExactAttemptBytes(t *testing.T) {
	scenario := seedAttemptScenario(t, true)

	if err := deliverScenarioToken(t, scenario, artifactAttemptFence{number: 1, runID: scenario.run1}, scenario.rel); err != nil {
		t.Fatalf("explicit older-attempt get: %v", err)
	}
	if err := deliverScenarioToken(t, scenario, artifactAttemptFence{number: 2, runID: scenario.run2}, scenario.rel); err != nil {
		t.Fatalf("explicit newer-attempt get: %v", err)
	}
}

// The selected attempt has no bytes anywhere; the older attempt does. The
// fenced retrieval refuses instead of falling back, writes no destination,
// and an unknown attempt number is an error.
func TestExplicitMissingAttemptRefusesInsteadOfFallingBack(t *testing.T) {
	scenario := seedAttemptScenario(t, false)

	dest := filepath.Join(t.TempDir(), "retrieved.json")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })
	cmd := &cobra.Command{}
	cmd.SetContext(withArtifactAttemptFence(nil, artifactAttemptFence{number: 2, runID: scenario.run2}))
	err := deliverArtifactToken(cmd, scenario.database, scenario.job.ID, scenario.job, scenario.rel, false, false)
	if err == nil {
		t.Fatal("fenced get succeeded from another attempt's bytes")
	}
	if _, statErr := os.Stat(dest); !os.IsNotExist(statErr) {
		t.Fatalf("refused retrieval wrote a destination: %v", statErr)
	}

	if _, selectErr := artifactAttemptSelectionForJob(scenario.database, scenario.job.ID, 9); selectErr == nil {
		t.Fatal("unknown attempt number resolved to an attempt")
	}
}

// A same-named body from another attempt cannot pass through the cache: a
// resident body that contradicts its row's recorded identity is refused
// before any byte reaches the destination. The bodies agree in size, so only
// the digest check can reject this one.
func TestCrossAttemptCacheContaminationIsRefused(t *testing.T) {
	scenario := seedAttemptScenario(t, false)

	stored := artifacts.LocalAttemptStoredPath(scenario.job.ID, scenario.run2, scenario.rel)
	bodyPath := filepath.Join(mustArtifactCacheDir(t), stored)
	if err := os.MkdirAll(filepath.Dir(bodyPath), 0o755); err != nil {
		t.Fatal(err)
	}
	contaminated := make([]byte, len(scenario.newBody))
	copy(contaminated, scenario.oldBody)
	if err := os.WriteFile(bodyPath, contaminated, 0o600); err != nil {
		t.Fatal(err)
	}
	newDigest := fmt.Sprintf("%x", sha256.Sum256(scenario.newBody))
	if err := db.UpsertArtifactExact(scenario.database, db.Artifact{
		JobID: scenario.job.ID, JobRunID: &scenario.run2, Path: scenario.rel,
		StoredPath: stored, SizeBytes: int64(len(scenario.newBody)), SHA256: newDigest,
		CreatedAt: *scenario.job.EndTime,
	}); err != nil {
		t.Fatal(err)
	}

	for _, fence := range []artifactAttemptFence{
		{},
		{number: 2, runID: scenario.run2},
	} {
		dest := filepath.Join(t.TempDir(), "retrieved.json")
		oldOutput := artifactOutput
		artifactOutput = dest
		cmd := &cobra.Command{}
		if fence.runID > 0 {
			cmd.SetContext(withArtifactAttemptFence(nil, fence))
		}
		err := deliverArtifactToken(cmd, scenario.database, scenario.job.ID, scenario.job, scenario.rel, false, false)
		artifactOutput = oldOutput
		if fence.runID == 0 {
			if err != nil {
				t.Fatalf("default retrieval could not recover the recorded older copy: %v", err)
			}
			got, readErr := os.ReadFile(dest)
			if readErr != nil || !bytes.Equal(got, scenario.oldBody) {
				t.Fatalf("default retrieval served unverified cache bytes: output=%q read_error=%v", got, readErr)
			}
			continue
		}
		if err == nil {
			t.Fatalf("contaminated cache body served (fence run %d)", fence.runID)
		}
		if _, statErr := os.Stat(dest); !os.IsNotExist(statErr) {
			t.Fatalf("contaminated retrieval wrote a destination: %v", statErr)
		}
	}
}

// Unqualified retrieval that falls back to a superseded attempt's bytes
// announces the exact provenance on stderr while stdout stays byte-exact.
func TestUnqualifiedSupersededFallbackAnnouncesProvenanceOnStderr(t *testing.T) {
	scenario := seedAttemptScenario(t, false)

	stdout, stderr, err := executeArtifactRetrievalCLI(t, "cat", strconv.FormatInt(scenario.job.ID, 10), scenario.rel)
	if err != nil {
		t.Fatalf("artifact cat: %v", err)
	}
	if !bytes.Equal(stdout, scenario.oldBody) {
		t.Fatalf("stdout is %d bytes (%q), want exactly the superseded attempt's %d bytes", len(stdout), stdout[:min(len(stdout), 32)], len(scenario.oldBody))
	}
	if strings.Contains(stderr, string(scenario.oldBody)) {
		t.Fatalf("provenance note leaked artifact bytes: %q", stderr)
	}
}

// Payloads are logical-job-scoped inputs with no attempt identity, so an
// explicit --attempt cannot select one.
func TestExplicitAttemptRefusesPayloadTokens(t *testing.T) {
	scenario := seedAttemptScenario(t, false)

	cmd := &cobra.Command{}
	cmd.SetContext(withArtifactAttemptFence(nil, artifactAttemptFence{number: 1, runID: scenario.run1}))
	err := deliverArtifactToken(cmd, scenario.database, scenario.job.ID, scenario.job, "payload:config", false, true)
	if err == nil {
		t.Fatal("explicit physical-attempt selection accepted a logical-job payload")
	}
}

// `get --all --attempt N` delivers exactly the selected attempt's rows: the
// older attempt's cached row under --attempt 1, the current attempt's
// published bytes under --attempt 2, never a blend.
func TestFetchAllArtifactsHonorsAttemptFence(t *testing.T) {
	scenario := seedAttemptScenario(t, true)
	outputDir := t.TempDir()

	for _, tc := range []struct {
		attempt  int
		wantBody []byte
	}{
		{attempt: 1, wantBody: scenario.oldBody},
		{attempt: 2, wantBody: scenario.newBody},
	} {
		oldOutput := artifactOutput
		artifactOutput = outputDir
		previousAttempt := artifactAttempt
		artifactAttempt = tc.attempt
		cmd := &cobra.Command{}
		cmd.SetOut(nil)
		cmd.SetErr(nil)
		var allErr error
		_ = captureStdout(t, func() {
			_ = captureStderr(t, func() {
				allErr = fetchAllArtifactsForJobs(cmd, []int64{scenario.job.ID})
			})
		})
		artifactOutput, artifactAttempt = oldOutput, previousAttempt
		if allErr != nil {
			t.Fatalf("get --all --attempt %d: %v", tc.attempt, allErr)
		}
		got, err := os.ReadFile(filepath.Join(outputDir, scenario.rel))
		if err != nil {
			t.Fatalf("get --all --attempt %d did not write the artifact: %v", tc.attempt, err)
		}
		if !bytes.Equal(got, tc.wantBody) {
			t.Fatalf("get --all --attempt %d delivered %q, want %q", tc.attempt, got, tc.wantBody)
		}
	}
}

func TestFetchAllMissingSelectedAttemptRefusesWithoutWriting(t *testing.T) {
	scenario := seedAttemptScenario(t, false)
	out := t.TempDir()
	_, _, err := executeArtifactRetrievalCLI(t, "get", "--all", strconv.FormatInt(scenario.job.ID, 10), "--attempt", "2", "-o", out)
	if err == nil {
		t.Fatal("get --all accepted an empty selected attempt while another attempt has bytes")
	}
	files, readErr := os.ReadDir(out)
	if readErr != nil || len(files) != 0 {
		t.Fatalf("refused selected attempt wrote files: files=%v error=%v", files, readErr)
	}
}

func TestFetchAllSupersededCopyDisclosesAttemptFacts(t *testing.T) {
	scenario := seedAttemptScenario(t, false)
	out := t.TempDir()
	_, stderr, err := executeArtifactRetrievalCLI(t, "get", "--all", strconv.FormatInt(scenario.job.ID, 10), "-o", out)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(out, scenario.rel))
	if err != nil || !bytes.Equal(got, scenario.oldBody) {
		t.Fatalf("superseded output=%q error=%v", got, err)
	}
	for _, fact := range []string{
		"current_run=" + strconv.FormatInt(scenario.run2, 10),
		"served_run=" + strconv.FormatInt(scenario.run1, 10),
	} {
		if !strings.Contains(stderr, fact) {
			t.Fatalf("superseded retrieval omitted provenance fact %s: %q", fact, stderr)
		}
	}
}

func TestFetchAllSelectedAttemptPrefersItsReadyPublication(t *testing.T) {
	scenario := seedAttemptScenario(t, false)
	final := []byte(`{"attempt":1,"complete":"final"}`)
	scenario.store.objects[scenario.oldKey] = final
	now := time.Now().Unix()
	if _, err := db.UpsertAttemptPublicationState(scenario.database, &db.AttemptPublicationState{
		AttemptID: scenario.run1, JobID: scenario.job.ID, Sequence: now, ObservedAt: now,
		ExecutionState: db.PublicationExecutionComplete, RequiredArtifactsState: db.PublicationStateReady,
		DrainState: db.PublicationStateReady,
		Artifacts:  []db.AttemptPublicationArtifact{{Name: scenario.rel, Path: scenario.rel, State: db.PublicationStateReady, PayloadKey: scenario.oldKey, Sequence: now}},
	}); err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	_, _, err := executeArtifactRetrievalCLI(t, "get", "--all", strconv.FormatInt(scenario.job.ID, 10), "--attempt", "1", "-o", out)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(out, scenario.rel))
	if err != nil || !bytes.Equal(got, final) {
		t.Fatalf("selected attempt returned %q error=%v, want its ready final publication %q", got, err, final)
	}
}

func TestFetchAllReadyPublicationSurvivesListingFailure(t *testing.T) {
	scenario := seedAttemptScenario(t, true)
	scenario.store.listErr = fmt.Errorf("publication listing unavailable")
	out := t.TempDir()
	_, _, err := executeArtifactRetrievalCLI(t, "get", "--all", strconv.FormatInt(scenario.job.ID, 10), "-o", out)
	if err == nil {
		t.Fatal("get --all concealed incomplete cloud enumeration")
	}
	got, readErr := os.ReadFile(filepath.Join(out, scenario.rel))
	if readErr != nil || !bytes.Equal(got, scenario.newBody) {
		t.Fatalf("ready publication was replaced by an older copy: output=%q read_error=%v command_error=%v", got, readErr, err)
	}
}

func TestResolveAllReadyPublicationExcludesOlderEpochsButKeepsDistinctPaths(t *testing.T) {
	scenario := seedAttemptScenario(t, false)
	secondOldBody := []byte(`{"attempt":2,"different":"older capture"}`)
	source := filepath.Join(t.TempDir(), "older.json")
	if err := os.WriteFile(source, secondOldBody, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(scenario.database, scenario.job.ID, scenario.run2, scenario.rel, source); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(scenario.database, scenario.job.ID, scenario.run1, "artifacts/"+scenario.rel, source); err != nil {
		t.Fatal(err)
	}
	current, err := db.CreateAttempt(scenario.database, scenario.job.ID, "", nil, db.StatusFailed)
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(scenario.database, scenario.job.ID)
	if err != nil {
		t.Fatal(err)
	}
	currentKey := r2keys.JobAttemptOutputsPrefix(job.ID, current) + scenario.rel
	scenario.store.objects[currentKey] = scenario.newBody
	now := time.Now().Unix()
	if _, err := db.UpsertAttemptPublicationState(scenario.database, &db.AttemptPublicationState{
		AttemptID: current, JobID: job.ID, Sequence: now, ObservedAt: now,
		ExecutionState: db.PublicationExecutionComplete, RequiredArtifactsState: db.PublicationStateReady,
		DrainState: db.PublicationStateFailed,
		Artifacts: []db.AttemptPublicationArtifact{{
			Name: scenario.rel, Path: scenario.rel, State: db.PublicationStateReady, PayloadKey: currentKey, Sequence: now,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	resolution, err := resolveAllArtifactRows(scenario.database, scenario.store, job.ID, job, artifactAttemptFence{})
	if err != nil {
		t.Fatal(err)
	}
	foundPublished, foundDistinct := false, false
	for _, row := range resolution.rows {
		switch row.RelPath {
		case scenario.rel:
			if row.Source != artifactSourceCloud || row.cloudFile == nil || row.cloudFile.R2Key != currentKey {
				t.Fatalf("current ready publication admitted a competing epoch: %+v", row)
			}
			foundPublished = true
		case "artifacts/" + scenario.rel:
			if row.Source != artifactSourceCache || row.RunID == nil || *row.RunID != scenario.run1 {
				t.Fatalf("distinct printed path lost its recorded copy: %+v", row)
			}
			foundDistinct = true
		}
	}
	if !foundPublished || !foundDistinct {
		t.Fatalf("all-artifact selection lost a required identity: current_publication=%v distinct_path=%v", foundPublished, foundDistinct)
	}
}

func TestCurrentAttemptResidentCacheSurvivesCloudTransportFailure(t *testing.T) {
	for _, configured := range []bool{false, true} {
		for _, operation := range []string{"cat", "get", "bulk"} {
			t.Run(fmt.Sprintf("configured=%t/%s", configured, operation), func(t *testing.T) {
				scenario := seedAttemptScenario(t, true)
				source := filepath.Join(t.TempDir(), "current.json")
				if err := os.WriteFile(source, scenario.newBody, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := artifacts.StoreLocalArtifactForRun(scenario.database, scenario.job.ID, scenario.run2, scenario.rel, source); err != nil {
					t.Fatal(err)
				}
				entries, err := db.ListArtifactsByRun(scenario.database, scenario.run2)
				if err != nil || len(entries) != 1 {
					t.Fatalf("current cache fixture: entries=%v error=%v", entries, err)
				}
				entry := entries[0]
				entry.CreatedAt = *scenario.job.EndTime + 120
				if err := db.UpsertArtifactExact(scenario.database, entry); err != nil {
					t.Fatal(err)
				}
				unavailable := fmt.Errorf("fixture cloud transport unavailable")
				scenario.store.objectSizeErr = map[string]error{scenario.newKey: unavailable}
				scenario.store.readerErr = map[string]error{scenario.newKey: unavailable}
				if !configured {
					buildArtifactR2Client = func() cloudOutputStore { return nil }
				}
				id := strconv.FormatInt(scenario.job.ID, 10)
				if operation == "cat" {
					stdout, _, err := executeArtifactRetrievalCLI(t, "cat", id, scenario.rel)
					if err != nil || !bytes.Equal(stdout, scenario.newBody) {
						t.Fatalf("cached cat: bytes=%q error=%v", stdout, err)
					}
					return
				}
				dest := t.TempDir()
				args := []string{"get", id, scenario.rel, "-o", filepath.Join(dest, "current.json")}
				path := filepath.Join(dest, "current.json")
				if operation == "bulk" {
					args = []string{"get", "--all", id, "-o", dest}
					path = filepath.Join(dest, scenario.rel)
				}
				_, _, err = executeArtifactRetrievalCLI(t, args[0], args[1:]...)
				if err != nil {
					t.Fatalf("cached %s: %v", operation, err)
				}
				got, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(got, scenario.newBody) {
					t.Fatalf("cached %s: bytes=%q error=%v", operation, got, err)
				}
			})
		}
	}
}

func TestCurrentPublicationPrecedesSupersededRegistryCopies(t *testing.T) {
	for _, evicted := range []bool{false, true} {
		for _, configured := range []bool{false, true} {
			for _, operation := range []string{"cat", "get", "bulk"} {
				t.Run(fmt.Sprintf("evicted=%t/configured=%t/%s", evicted, configured, operation), func(t *testing.T) {
					scenario := seedAttemptScenario(t, true)
					if evicted {
						entry, err := db.FindArtifactByNameOrPath(scenario.database, scenario.job.ID, scenario.rel)
						if err != nil {
							t.Fatal(err)
						}
						path, err := artifacts.LocalCachePathFromStored(entry.StoredPath)
						if err != nil {
							t.Fatal(err)
						}
						if err := os.Remove(path); err != nil {
							t.Fatal(err)
						}
					}
					if !configured {
						buildArtifactR2Client = func() cloudOutputStore { return nil }
					}
					id := strconv.FormatInt(scenario.job.ID, 10)
					dest := t.TempDir()
					args := []string{"cat", id, scenario.rel}
					path := ""
					if operation == "get" {
						path = filepath.Join(dest, "current.json")
						args = []string{"get", id, scenario.rel, "-o", path}
					} else if operation == "bulk" {
						path = filepath.Join(dest, scenario.rel)
						args = []string{"get", "--all", id, "-o", dest}
					}
					stdout, _, err := executeArtifactRetrievalCLI(t, args[0], args[1:]...)
					if !configured {
						if err == nil {
							t.Fatal("current publication became superseded bytes when cloud transport was unconfigured")
						}
						if operation == "cat" && len(stdout) != 0 {
							t.Fatalf("refused cat emitted artifact bytes: %q", stdout)
						}
						entries, readErr := os.ReadDir(dest)
						if readErr != nil || len(entries) != 0 {
							t.Fatalf("refused retrieval wrote a body: entries=%v error=%v", entries, readErr)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					got := []byte(stdout)
					if path != "" {
						got, err = os.ReadFile(path)
						if err != nil {
							t.Fatal(err)
						}
					}
					if !bytes.Equal(got, scenario.newBody) {
						t.Fatalf("current publication displaced by superseded registry copy: %q", got)
					}
				})
			}
		}
	}
}

func TestAttemptArtifactListScopesObjectsAndReportsHash(t *testing.T) {
	scenario := seedAttemptScenario(t, false)
	scenario.store.objects[scenario.newKey] = scenario.newBody

	listing, err := listAttemptArtifacts(scenario.database, scenario.store, scenario.job.ID, 2)
	if err != nil {
		t.Fatalf("list attempt artifacts: %v", err)
	}
	if listing.State != "known" || listing.RunID != scenario.run2 {
		t.Fatalf("listing identity = state %q run %d, want known run %d", listing.State, listing.RunID, scenario.run2)
	}
	if len(listing.Artifacts) != 1 {
		t.Fatalf("listed %d artifacts, want only the selected attempt's object: %+v", len(listing.Artifacts), listing.Artifacts)
	}
	artifact := listing.Artifacts[0]
	if artifact.Key != scenario.newKey || artifact.Path != scenario.rel || artifact.SizeBytes != int64(len(scenario.newBody)) {
		t.Fatalf("artifact = %+v, want selected key/path/size", artifact)
	}
	wantHash := fmt.Sprintf("%x", sha256.Sum256(scenario.newBody))
	if artifact.SHA256 != wantHash {
		t.Fatalf("SHA256 = %q, want %q", artifact.SHA256, wantHash)
	}
}

func TestAttemptArtifactListAbsenceAndListingFailureAreUnknown(t *testing.T) {
	t.Run("no objects", func(t *testing.T) {
		scenario := seedAttemptScenario(t, false)
		listing, err := listAttemptArtifacts(scenario.database, scenario.store, scenario.job.ID, 2)
		if err == nil || listing.State != "unknown" || len(listing.Artifacts) != 0 {
			t.Fatalf("listing = %+v, error %v; missing attempt prefix must remain unknown", listing, err)
		}
	})
	t.Run("listing error", func(t *testing.T) {
		scenario := seedAttemptScenario(t, false)
		scenario.store.listErr = errors.New("R2 unavailable")
		listing, err := listAttemptArtifacts(scenario.database, scenario.store, scenario.job.ID, 2)
		if err == nil || listing.State != "unknown" || !strings.Contains(listing.Error, "R2 listing failed") {
			t.Fatalf("listing = %+v, error %v; failed listing must remain unknown", listing, err)
		}
	})
}

func TestAttemptArtifactListDoesNotMarkFailedUnpublishedObjectsReady(t *testing.T) {
	scenario := seedAttemptScenario(t, false)
	scenario.store.objects[scenario.newKey] = scenario.newBody

	listing, err := listAttemptArtifacts(scenario.database, scenario.store, scenario.job.ID, 2)
	if err != nil {
		t.Fatalf("list attempt artifacts: %v", err)
	}
	if listing.PublicationState != "unpublished" || len(listing.Artifacts) != 1 ||
		listing.Artifacts[0].PublicationState != "unpublished" {
		t.Fatalf("failed attempt was reported ready: %+v", listing)
	}
	publication, err := db.GetAttemptPublicationState(scenario.database, scenario.run2)
	if err != nil {
		t.Fatalf("read publication state: %v", err)
	}
	if len(publication.Artifacts) != 0 {
		t.Fatalf("read-only listing changed publication state: %+v", publication.Artifacts)
	}
}

func TestAttemptArtifactListKeepsDistinctKeysWithSameDisplayPath(t *testing.T) {
	scenario := seedAttemptScenario(t, false)
	outputKey := r2keys.JobAttemptOutputsPrefix(scenario.job.ID, scenario.run2) + "artifacts/report.txt"
	artifactKey := r2keys.JobAttemptArtifactFilesPrefix(scenario.job.ID, scenario.run2) + "report.txt"
	scenario.store.objects[outputKey] = []byte("outputs backing")
	scenario.store.objects[artifactKey] = []byte("artifact backing")

	listing, err := listAttemptArtifacts(scenario.database, scenario.store, scenario.job.ID, 2)
	if err != nil {
		t.Fatalf("list attempt artifacts: %v", err)
	}
	keys := map[string]bool{}
	for _, artifact := range listing.Artifacts {
		keys[artifact.Key] = true
	}
	if len(listing.Artifacts) != 2 || !keys[outputKey] || !keys[artifactKey] {
		t.Fatalf("listing lost one of two R2 keys with the same display path: %+v", listing.Artifacts)
	}
}

func TestAttemptArtifactListUsesPayloadKeyForReadyState(t *testing.T) {
	scenario := seedAttemptScenario(t, false)
	displayPath := "artifacts/report.txt"
	outputKey := r2keys.JobAttemptOutputsPrefix(scenario.job.ID, scenario.run2) + displayPath
	fileKey := r2keys.JobAttemptArtifactFilesPrefix(scenario.job.ID, scenario.run2) + "report.txt"
	directoryPrefix := r2keys.JobAttemptOutputsPrefix(scenario.job.ID, scenario.run2) + "output/bundle"
	childKey := directoryPrefix + "/metrics.json"
	outsideKey := directoryPrefix + "-other/metrics.json"
	for key, body := range map[string][]byte{
		outputKey:  []byte("different object with matching display path"),
		fileKey:    []byte("published file"),
		childKey:   []byte("published directory member"),
		outsideKey: []byte("not a directory member"),
	} {
		scenario.store.objects[key] = body
	}
	now := time.Now().Unix()
	if _, err := db.UpsertAttemptPublicationState(scenario.database, &db.AttemptPublicationState{
		AttemptID: scenario.run2, JobID: scenario.job.ID, Sequence: now, ObservedAt: now,
		ExecutionState: db.PublicationExecutionComplete, RequiredArtifactsState: db.PublicationStateReady,
		DrainState: db.PublicationStateFailed,
		Artifacts: []db.AttemptPublicationArtifact{
			{Name: displayPath, Path: displayPath, State: db.PublicationStateReady, PayloadKey: fileKey, Sequence: now},
			{Name: "bundle", Path: "output/bundle", State: db.PublicationStateReady, PayloadKey: directoryPrefix, Sequence: now},
		},
	}); err != nil {
		t.Fatalf("seed publication: %v", err)
	}

	listing, err := listAttemptArtifacts(scenario.database, scenario.store, scenario.job.ID, 2)
	if err != nil {
		t.Fatalf("list attempt artifacts: %v", err)
	}
	states := make(map[string]string, len(listing.Artifacts))
	for _, artifact := range listing.Artifacts {
		states[artifact.Key] = artifact.PublicationState
	}
	if states[outputKey] != "unpublished" || states[fileKey] != db.PublicationStateReady ||
		states[childKey] != "unpublished" || states[outsideKey] != "unpublished" {
		t.Fatalf("publication readiness did not follow proven object keys: %+v", states)
	}
}

func TestReadyFilePublicationDoesNotMarkChildObjectReady(t *testing.T) {
	scenario := seedAttemptScenario(t, false)
	publishedKey := r2keys.JobAttemptOutputsPrefix(scenario.job.ID, scenario.run2) + "output/report.txt"
	childKey := publishedKey + "/metadata.json"
	scenario.store.objects[publishedKey] = []byte("published file")
	scenario.store.objects[childKey] = []byte("distinct child object")
	now := time.Now().Unix()
	if _, err := db.UpsertAttemptPublicationState(scenario.database, &db.AttemptPublicationState{
		AttemptID: scenario.run2, JobID: scenario.job.ID, Sequence: now, ObservedAt: now,
		ExecutionState: db.PublicationExecutionComplete, RequiredArtifactsState: db.PublicationStateReady,
		DrainState: db.PublicationStateFailed,
		Artifacts: []db.AttemptPublicationArtifact{{
			Name: "report", Path: "output/report.txt", State: db.PublicationStateReady,
			PayloadKey: publishedKey, Sequence: now,
		}},
	}); err != nil {
		t.Fatalf("seed ready file publication: %v", err)
	}

	listing, err := listAttemptArtifacts(scenario.database, scenario.store, scenario.job.ID, 2)
	if err != nil {
		t.Fatalf("list attempt artifacts: %v", err)
	}
	states := make(map[string]string, len(listing.Artifacts))
	for _, artifact := range listing.Artifacts {
		states[artifact.Key] = artifact.PublicationState
	}
	if states[publishedKey] != db.PublicationStateReady || states[childKey] != "unpublished" {
		t.Fatalf("ready file publication incorrectly applied to child object: %+v", states)
	}
}

func TestArtifactListMultiJobJSONIsJSONLines(t *testing.T) {
	scenario := seedAttemptScenario(t, false)
	scenario.store.objects[scenario.newKey] = scenario.newBody
	secondJobID, err := db.RecordQueued(scenario.database, "", "/tmp/project", "echo second", "cloud")
	if err != nil {
		t.Fatalf("create second job: %v", err)
	}
	secondRun, err := db.CreateAttempt(scenario.database, secondJobID, "", nil, db.StatusFailed)
	if err != nil {
		t.Fatalf("create second job attempt: %v", err)
	}
	secondJob, err := db.GetJobByID(scenario.database, secondJobID)
	if err != nil {
		t.Fatalf("read second job: %v", err)
	}
	secondKey := r2keys.JobAttemptOutputsPrefix(secondJob.ID, secondRun) + "output/second.txt"
	scenario.store.objects[secondKey] = []byte("second job output")

	oldOpen := openArtifactListDatabase
	openArtifactListDatabase = func() (*sql.DB, error) { return scenario.database, nil }
	t.Cleanup(func() { openArtifactListDatabase = oldOpen })
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return scenario.store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	oldAttempt, oldJSON, oldSync := artifactAttempt, artifactListJSON, artifactListSync
	artifactAttempt, artifactListJSON, artifactListSync = 1, true, false
	t.Cleanup(func() { artifactAttempt, artifactListJSON, artifactListSync = oldAttempt, oldJSON, oldSync })

	var stdout bytes.Buffer
	command := &cobra.Command{}
	command.SetOut(&stdout)
	command.SetErr(io.Discard)
	err = runArtifactList(command, []string{
		strconv.FormatInt(scenario.job.ID, 10),
		strconv.FormatInt(secondJob.ID, 10),
	})
	if err != nil {
		t.Fatalf("run multi-job artifact list: %v", err)
	}
	decoder := json.NewDecoder(&stdout)
	var listings []attemptArtifactList
	for {
		var listing attemptArtifactList
		if err := decoder.Decode(&listing); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("stdout is not JSON Lines: %v; output=%q", err, stdout.String())
		}
		listings = append(listings, listing)
	}
	if len(listings) != 2 || listings[0].JobID != scenario.job.ID || listings[1].JobID != secondJob.ID {
		t.Fatalf("JSON Lines records = %+v; want one record per job", listings)
	}
}
