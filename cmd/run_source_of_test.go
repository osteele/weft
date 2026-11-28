package cmd

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/spf13/cobra"
)

// sourceOfTestStore substitutes only the object-store boundary. It records
// every read and existence check so tests can prove which objects reuse
// touched; it has no write methods, so reuse cannot upload anything.
type sourceOfTestStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	gets    []string
	heads   []string
}

func newSourceOfTestStore() *sourceOfTestStore {
	return &sourceOfTestStore{objects: map[string][]byte{}}
}

func (s *sourceOfTestStore) GetObjectReader(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets = append(s.gets, key)
	data, ok := s.objects[key]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), data...))), nil
}

func (s *sourceOfTestStore) ObjectExists(_ context.Context, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.heads = append(s.heads, key)
	_, ok := s.objects[key]
	return ok, nil
}

func (s *sourceOfTestStore) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets, s.heads = nil, nil
}

func (s *sourceOfTestStore) fetched() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.gets)
}

func (s *sourceOfTestStore) checked() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.heads)
}

// sourceOfHarness prepares a hub-local explicit-host submission whose only
// substituted boundaries are the object store, SSH, the daemon starter, and
// the fresh-capture uploader (which must not run under --source-of).
type sourceOfHarness struct {
	store      *sourceOfTestStore
	tmp        string
	pinCalls   []string
	allowFresh bool
}

func newSourceOfHarness(t *testing.T) *sourceOfHarness {
	t.Helper()
	h := &sourceOfHarness{store: newSourceOfTestStore(), tmp: t.TempDir()}
	configPath := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(configPath, []byte("[hosts.host-alpha]\nbackend = \"queue-runner\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(config.SetConfigPathsForTesting(configPath, ""))
	prevStore := newSourceOfStore
	newSourceOfStore = func() (sourceOfObjectStore, error) { return h.store, nil }
	t.Cleanup(func() { newSourceOfStore = prevStore })
	t.Cleanup(inventory.SetHosts([]inventory.HostSpec{{Name: "host-alpha", CPUCores: 8, Memory: "32GB"}}))
	t.Cleanup(ssh.SetRunner(func(_, _ string) (string, string, error) { return "", "", nil }))
	prevRecord, prevEnsure := recordQueuedJobMutationFunc, ensureDaemonStartedFunc
	t.Cleanup(func() { recordQueuedJobMutationFunc, ensureDaemonStartedFunc = prevRecord, prevEnsure })
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	return h
}

// begin resets run globals for one invocation and installs the capture
// recorder. Fresh capture is refused unless allowFresh is set.
func (h *sourceOfHarness) begin(t *testing.T) {
	t.Helper()
	resetRunGlobals(t)
	h.store.reset()
	h.pinCalls = nil
	captured := pinRunSourceSnapshotFunc
	pinRunSourceSnapshotFunc = func(ctx context.Context, database *sql.DB, localDir string, inputs []string, commands []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
		h.pinCalls = append(h.pinCalls, localDir)
		if !h.allowFresh {
			return nil, nil, fmt.Errorf("unexpected fresh source capture of %s", localDir)
		}
		return captured(ctx, database, localDir, inputs, commands)
	}
	t.Setenv("TMPDIR", h.tmp)
}

func (h *sourceOfHarness) assertViewCleaned(t *testing.T) {
	t.Helper()
	leftovers, err := filepath.Glob(filepath.Join(h.tmp, "weft-source-of-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(leftovers) != 0 {
		t.Fatalf("source view scratch was not cleaned up: %v", leftovers)
	}
}

func runSourceOfCommand(t *testing.T, args ...string) (string, error) {
	t.Helper()
	return runSourceOfCommandWithInputs(t, nil, args...)
}

// runSourceOfCommandWithInputs sets --input values after the test command is
// built, because binding the flag resets runInputs to its default.
func runSourceOfCommandWithInputs(t *testing.T, inputs []string, args ...string) (string, error) {
	t.Helper()
	cmd := newRunTestCommand()
	runInputs = slices.Clone(inputs)
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	err := runRun(cmd, args)
	return out.String(), err
}

func writeSourceOfProject(t *testing.T, dir, label string, cpuCores int, wallTime string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	weftToml := fmt.Sprintf("[outputs]\ndirs = [%q]\n", label+"-out/")
	if err := os.WriteFile(filepath.Join(dir, ".weft.toml"), []byte(weftToml), 0o644); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf("# /// script\n# [tool.weft]\n# cpu-cores = %d\n# wall-time = %q\n# tags = [%q]\n# ///\nprint(%q)\n", cpuCores, wallTime, label, label)
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
}

// captureSourceOfFixture captures dir with the production cloud source
// capture and publishes its root archives into the store, as an upload would.
// The capture runs against the caller's owning database: the manifest build
// registers and seals its publication-use holds in that private ledger, and
// a nested SetupTestDB here would repoint db.Path at a throwaway database the
// test's own jobs never lived in.
func captureSourceOfFixture(t *testing.T, database *sql.DB, store *sourceOfTestStore, dir, command string) *db.JobSourceMetadata {
	t.Helper()
	// Project configuration is excluded from ordinary source sync. Declare it
	// explicitly so these fixtures actually contain the config they inspect.
	manifest, tarPaths, err := srcsync.BuildCloudSourceManifestForInputsAndCommands(context.Background(), database, dir, []string{"local:.weft.toml"}, []string{command})
	if err != nil {
		t.Fatalf("capture fixture: %v", err)
	}
	if len(tarPaths) != len(manifest.Roots) {
		t.Fatalf("capture produced %d archives for %d roots", len(tarPaths), len(manifest.Roots))
	}
	for i, tarPath := range tarPaths {
		data, err := os.ReadFile(tarPath)
		if err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(tarPath)
		store.objects[manifest.Roots[i].R2Key] = data
	}
	return jobSourceMetadataFromManifest(manifest, true)
}

type sourceOfTarEntry struct {
	name string
	body string
	link string
}

type manualSourceOfRoot struct {
	basename string
	entries  []sourceOfTarEntry
	blobs    map[string]string
}

func buildSourceOfArchive(t *testing.T, entries []sourceOfTarEntry) ([]byte, string) {
	t.Helper()
	var raw bytes.Buffer
	tw := tar.NewWriter(&raw)
	for _, entry := range entries {
		hdr := &tar.Header{Name: entry.name, Mode: 0o644, Typeflag: tar.TypeReg, Size: int64(len(entry.body))}
		if entry.link != "" {
			hdr = &tar.Header{Name: entry.name, Mode: 0o777, Typeflag: tar.TypeSymlink, Linkname: entry.link}
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if entry.link == "" {
			if _, err := tw.Write([]byte(entry.body)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	var compressed bytes.Buffer
	gw := gzip.NewWriter(&compressed)
	if _, err := gw.Write(raw.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	return compressed.Bytes(), sha256HexOf(raw.Bytes())
}

// manualSourceOfClosure builds a real canonical-tar and blob closure for
// shapes the capture code would not produce on demand (small diverted blobs,
// crafted symlinks), with the production manifest identity.
func manualSourceOfClosure(t *testing.T, store *sourceOfTestStore, roots ...manualSourceOfRoot) *db.JobSourceMetadata {
	t.Helper()
	pin := &db.JobSourcePinMetadata{}
	identities := make([]dataplane.SourceManifestRoot, 0, len(roots))
	for i, root := range roots {
		archive, hash := buildSourceOfArchive(t, root.entries)
		key := dataplane.SourceTarballV2(hash)
		store.objects[key] = archive
		rels := make([]string, 0, len(root.blobs))
		for rel := range root.blobs {
			rels = append(rels, rel)
		}
		sort.Strings(rels)
		var blobs []dataplane.SourceBlob
		for _, rel := range rels {
			content := []byte(root.blobs[rel])
			sum := sha256HexOf(content)
			blobKey := dataplane.NamedAsset(sum)
			store.objects[blobKey] = content
			blobs = append(blobs, dataplane.SourceBlob{R2Key: blobKey, RelPath: rel, SHA256: sum})
		}
		mountRel := "."
		if i > 0 {
			mountRel = ".." + string(filepath.Separator) + root.basename
		}
		pin.Roots = append(pin.Roots, db.JobSourcePinRootMetadata{
			LocalPath: "/recorded/" + root.basename, MountBasename: root.basename, MountRel: mountRel,
			Hash: hash, R2Key: key, Blobs: blobs,
		})
		identities = append(identities, dataplane.SourceManifestRoot{MountBasename: root.basename, Hash: hash, R2Key: key, Blobs: blobs})
	}
	manifestHash, err := dataplane.SourceManifestSHA256(identities)
	if err != nil {
		t.Fatal(err)
	}
	pin.Hash = manifestHash
	return &db.JobSourceMetadata{Hash: manifestHash, Pin: pin}
}

func recordSourceJob(t *testing.T, database *sql.DB, workingDir, command, project string, source *db.JobSourceMetadata) int64 {
	t.Helper()
	jobID, err := db.RecordQueued(database, "host-alpha", workingDir, command, "source job")
	if err != nil {
		t.Fatal(err)
	}
	if project != "" {
		if err := db.SetJobProject(database, jobID, project); err != nil {
			t.Fatal(err)
		}
	}
	if source != nil {
		if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: source}); err != nil {
			t.Fatal(err)
		}
		attempts, err := db.ListAttempts(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.SetJobAttemptMetadata(database, jobID, attempts[0].ID, &db.JobMetadata{Source: source}); err != nil {
			t.Fatal(err)
		}
	}
	return jobID
}

func withVerifiedExecution(source *db.JobSourceMetadata) *db.JobSourceMetadata {
	copied := *source
	copied.Execution = &db.JobSourceExecutionMetadata{
		SubmittedIdentityKind: db.SourceIdentityManifestV2, SubmittedSHA256: source.Pin.Hash,
		DispatchMode: "pinned_inventory_manifest", IdentityKind: db.SourceIdentityManifestV2,
		DispatchedSHA256: source.Pin.Hash, VerifiedSHA256: source.Pin.Hash,
		Verification: db.SourceVerificationVerified, VerifiedAt: 1700000000, AgentVersion: "old-agent", RootCount: len(source.Pin.Roots),
	}
	return &copied
}

func openSourceOfDB(t *testing.T) *sql.DB {
	t.Helper()
	database, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	return database
}

func jobCount(t *testing.T, database *sql.DB) int {
	t.Helper()
	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func latestJob(t *testing.T, database *sql.DB) *db.Job {
	t.Helper()
	var id int64
	if err := database.QueryRow(`SELECT MAX(id) FROM jobs`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil || job == nil {
		t.Fatalf("read job %d: %v", id, err)
	}
	return job
}

type sourceJobSnapshot struct {
	Job      *db.Job
	Attempts []db.JobAttempt
}

func snapshotSourceJob(t *testing.T, database *sql.DB, jobID int64) sourceJobSnapshot {
	t.Helper()
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	return sourceJobSnapshot{Job: job, Attempts: attempts}
}

func assertSourceJobUnchanged(t *testing.T, database *sql.DB, before sourceJobSnapshot) {
	t.Helper()
	after := snapshotSourceJob(t, database, before.Job.ID)
	if !reflect.DeepEqual(after.Job.Metadata, before.Job.Metadata) || after.Job.Status != before.Job.Status ||
		after.Job.Command != before.Job.Command || after.Job.WorkingDir != before.Job.WorkingDir {
		t.Fatalf("source job mutated:\nbefore=%+v\nafter=%+v", before.Job, after.Job)
	}
	if len(after.Attempts) != len(before.Attempts) {
		t.Fatalf("source job attempts changed: before=%d after=%d", len(before.Attempts), len(after.Attempts))
	}
	for i := range before.Attempts {
		if !reflect.DeepEqual(after.Attempts[i], before.Attempts[i]) {
			t.Fatalf("source attempt #%d mutated:\nbefore=%+v\nafter=%+v", before.Attempts[i].AttemptNumber, before.Attempts[i], after.Attempts[i])
		}
	}
}

func inspectSourceJSON(t *testing.T, jobID int64) sourceInspection {
	t.Helper()
	resetSourceFlags(t)
	sourceJSON = true
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runSourceInspect(cmd, []string{ids.FormatJobID(jobID)}); err != nil {
		t.Fatalf("source inspect: %v", err)
	}
	var view sourceInspection
	if err := json.Unmarshal(out.Bytes(), &view); err != nil {
		t.Fatalf("inspect JSON: %v\n%s", err, out.String())
	}
	return view
}

// The central contract: a new job adopts exactly the selected historical
// attempt's closure, with source-derived constraints taken from that closure
// even though the current tree at the recorded working directory conflicts
// (and lacks the script entirely). Default selection takes the latest
// attempt. Nothing is captured or uploaded; the source job is untouched.
func TestRunSourceOfReusesSelectedClosureWithoutCapture(t *testing.T) {
	database := db.SetupTestDB(t)
	h := newSourceOfHarness(t)
	proj := filepath.Join(t.TempDir(), "proj")

	writeSourceOfProject(t, proj, "snap-v1", 3, "7m")
	v1 := captureSourceOfFixture(t, database, h.store, proj, "python train.py")
	writeSourceOfProject(t, proj, "snap-v2", 4, "9m")
	v2 := captureSourceOfFixture(t, database, h.store, proj, "python train.py")
	if v1.Pin.Hash == v2.Pin.Hash {
		t.Fatal("fixture closures must differ")
	}

	srcID := recordSourceJob(t, database, proj, "python train.py", "snapshot-proj", withVerifiedExecution(v1))
	attempts, err := db.ListAttempts(database, srcID)
	if err != nil {
		t.Fatal(err)
	}
	attempt1 := attempts[0]
	if err := db.MarkAttemptQueuedByID(database, srcID); err != nil {
		t.Fatal(err)
	}
	attempts, err = db.ListAttempts(database, srcID)
	if err != nil {
		t.Fatal(err)
	}
	attempt2 := attempts[0]
	if attempt2.AttemptNumber != 2 {
		t.Fatalf("latest attempt = #%d, want #2", attempt2.AttemptNumber)
	}
	if err := db.SetJobAttemptMetadata(database, srcID, attempt2.ID, &db.JobMetadata{Source: withVerifiedExecution(v2)}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, srcID, &db.JobMetadata{Source: withVerifiedExecution(v2)}); err != nil {
		t.Fatal(err)
	}

	// The current tree now conflicts with both closures and has no script.
	if err := os.WriteFile(filepath.Join(proj, ".weft.toml"), []byte("[outputs]\ndirs = [\"current-out/\"]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(proj, "train.py")); err != nil {
		t.Fatal(err)
	}
	before := snapshotSourceJob(t, database, srcID)
	database.Close()

	for _, tc := range []struct {
		name        string
		attempt     string
		want        *db.JobSourceMetadata
		wantAttempt db.JobAttempt
		label       string
		cores       int
		wall        int
	}{
		{name: "historical attempt", attempt: "1", want: v1, wantAttempt: attempt1, label: "snap-v1", cores: 3, wall: 420},
		{name: "default latest attempt", attempt: "", want: v2, wantAttempt: attempt2, label: "snap-v2", cores: 4, wall: 540},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.begin(t)
			runHost = "host-alpha"
			runNoSync = true
			runSourceOfRaw = ids.FormatJobID(srcID)
			runSourceAttemptRaw = tc.attempt
			runEnvVars = []string{"MODE=override"}
			out, err := runSourceOfCommand(t, "python train.py --mode override")
			if err != nil {
				t.Fatalf("runRun --source-of: %v\n%s", err, out)
			}
			if len(h.pinCalls) != 0 {
				t.Fatalf("--source-of captured the current tree: %v", h.pinCalls)
			}
			h.assertViewCleaned(t)

			readDB := openSourceOfDB(t)
			job := latestJob(t, readDB)
			if job.ID == srcID {
				t.Fatal("no new job identity was created")
			}
			if job.Command != "python train.py --mode override" || !slices.Contains(job.EnvVars, "MODE=override") {
				t.Fatalf("override command/env lost: command=%q env=%v", job.Command, job.EnvVars)
			}
			if job.WorkingDir != proj || job.Project != "snapshot-proj" {
				t.Fatalf("source identity not kept: working_dir=%q project=%q", job.WorkingDir, job.Project)
			}
			source := job.Metadata.Source
			if source == nil || source.Pin == nil || !reflect.DeepEqual(source.Pin, tc.want.Pin) || source.Hash != tc.want.Pin.Hash {
				t.Fatalf("new job pin = %+v, want selected closure %+v", source, tc.want.Pin)
			}
			if source.Execution != nil {
				t.Fatalf("prior execution evidence leaked into new job: %+v", source.Execution)
			}
			wantOrigin := db.JobSourceReuseMetadata{JobID: srcID, AttemptID: tc.wantAttempt.ID, AttemptNumber: tc.wantAttempt.AttemptNumber}
			if source.ReusedFrom == nil || *source.ReusedFrom != wantOrigin {
				t.Fatalf("reused_from = %+v, want %+v", source.ReusedFrom, wantOrigin)
			}
			// Source-derived constraints come from the selected closure,
			// not from the conflicting (and script-less) current tree.
			if !slices.Contains(job.Tags, tc.label) || slices.Contains(job.Tags, "current") {
				t.Fatalf("tags = %v, want closure script tag %q", job.Tags, tc.label)
			}
			if !reflect.DeepEqual(job.OutputDirs, []string{tc.label + "-out/"}) {
				t.Fatalf("output dirs = %v, want closure .weft.toml", job.OutputDirs)
			}
			if job.RequestedCPUCores() != tc.cores || job.Metadata.WallTimeSeconds != tc.wall {
				t.Fatalf("script constraints cores=%d wall=%d, want %d/%d", job.RequestedCPUCores(), job.Metadata.WallTimeSeconds, tc.cores, tc.wall)
			}
			newAttempts, err := db.ListAttempts(readDB, job.ID)
			if err != nil {
				t.Fatal(err)
			}
			for _, attempt := range newAttempts {
				if attempt.Metadata != nil && attempt.Metadata.Source != nil && attempt.Metadata.Source.Execution != nil {
					t.Fatalf("new attempt carries execution evidence: %+v", attempt.Metadata.Source.Execution)
				}
			}
			for _, key := range h.store.fetched() {
				found := false
				for _, root := range tc.want.Pin.Roots {
					found = found || key == root.R2Key
				}
				if !found {
					t.Fatalf("reuse fetched %s, which is not in the selected closure", key)
				}
			}
			view := inspectSourceJSON(t, job.ID)
			if view.Verdict != db.SourceVerificationPending || view.Submitted == nil || view.Submitted.SHA256 != tc.want.Pin.Hash {
				t.Fatalf("inspect = %+v, want pending submitted %s", view, tc.want.Pin.Hash)
			}
			if view.ReusedFrom == nil || view.ReusedFrom.JobID != ids.FormatJobID(srcID) || view.ReusedFrom.Attempt != tc.wantAttempt.AttemptNumber || view.ReusedFrom.AttemptID != tc.wantAttempt.ID {
				t.Fatalf("inspect reused_from = %+v", view.ReusedFrom)
			}
			assertSourceJobUnchanged(t, readDB, before)
		})
	}
}

// Without --source-of, default run and --from keep fresh-tree capture: the
// capture boundary sees the current directory and the new job's pin is the
// current tree's, with no reuse marker.
func TestRunWithoutSourceOfStillCapturesFreshTree(t *testing.T) {
	database := db.SetupTestDB(t)
	h := newSourceOfHarness(t)
	h.allowFresh = true
	proj := filepath.Join(t.TempDir(), "proj")
	writeSourceOfProject(t, proj, "snap-v1", 3, "7m")
	recorded := captureSourceOfFixture(t, database, h.store, proj, "python train.py")
	srcID := recordSourceJob(t, database, proj, "python train.py", "snapshot-proj", recorded)
	writeSourceOfProject(t, proj, "current", 5, "11m")
	database.Close()

	for _, tc := range []struct {
		name string
		from bool
	}{{name: "default run"}, {name: "from settings copy", from: true}} {
		t.Run(tc.name, func(t *testing.T) {
			h.begin(t)
			runDraft = true
			args := []string{"python train.py"}
			if tc.from {
				runFromRaw = ids.FormatJobID(srcID)
				args = nil
			} else {
				runDir = proj
			}
			out, err := runSourceOfCommand(t, args...)
			if err != nil {
				t.Fatalf("runRun: %v\n%s", err, out)
			}
			if len(h.pinCalls) != 1 || h.pinCalls[0] != proj {
				t.Fatalf("fresh capture calls = %v, want one capture of %s", h.pinCalls, proj)
			}
			if got := h.store.fetched(); len(got) != 0 {
				t.Fatalf("fresh run read recorded closure objects: %v", got)
			}
			job := latestJob(t, openSourceOfDB(t))
			source := job.Metadata.Source
			if source == nil || source.Pin == nil || source.ReusedFrom != nil || source.Pin.Hash == recorded.Pin.Hash {
				t.Fatalf("fresh run source = %+v, want new current-tree pin without reuse marker", source)
			}
			if !slices.Contains(job.Tags, "current") || slices.Contains(job.Tags, "snap-v1") {
				t.Fatalf("fresh run tags = %v, want current tree metadata", job.Tags)
			}
		})
	}
}

// --from copies settings while --source-of independently supplies source:
// the command and description come from the --from job, the closure,
// working directory, and project from the --source-of job.
func TestRunSourceOfCombinesIndependentlyWithFrom(t *testing.T) {
	database := db.SetupTestDB(t)
	h := newSourceOfHarness(t)
	proj := filepath.Join(t.TempDir(), "proj")
	writeSourceOfProject(t, proj, "snap-v1", 3, "7m")
	recorded := captureSourceOfFixture(t, database, h.store, proj, "python train.py")
	srcID := recordSourceJob(t, database, proj, "python train.py", "snapshot-proj", recorded)
	fromID, err := db.RecordQueued(database, "host-alpha", "/elsewhere/settings", "python train.py --from-settings", "settings description")
	if err != nil {
		t.Fatal(err)
	}
	database.Close()

	h.begin(t)
	runDraft = true
	runFromRaw = ids.FormatJobID(fromID)
	runSourceOfRaw = ids.FormatJobID(srcID)
	out, err := runSourceOfCommand(t)
	if err != nil {
		t.Fatalf("runRun --from --source-of: %v\n%s", err, out)
	}
	if len(h.pinCalls) != 0 {
		t.Fatalf("captured current tree: %v", h.pinCalls)
	}
	job := latestJob(t, openSourceOfDB(t))
	if job.Command != "python train.py --from-settings" || job.Description != "settings description" {
		t.Fatalf("--from settings not copied: command=%q description=%q", job.Command, job.Description)
	}
	if job.WorkingDir != proj || job.Project != "snapshot-proj" {
		t.Fatalf("source identity replaced by --from: working_dir=%q project=%q", job.WorkingDir, job.Project)
	}
	if job.Metadata.Source == nil || !reflect.DeepEqual(job.Metadata.Source.Pin, recorded.Pin) || job.Metadata.Source.ReusedFrom == nil || job.Metadata.Source.ReusedFrom.JobID != srcID {
		t.Fatalf("source = %+v, want reused closure of %d", job.Metadata.Source, srcID)
	}
}

// An unplaced job's submission-time record is its only source identity: the
// default selector may reuse it and reports a zero attempt honestly, while a
// positive selector refuses instead of falling back to the job record.
func TestRunSourceOfJobRecordFallbackOnlyForDefaultSelector(t *testing.T) {
	database := db.SetupTestDB(t)
	h := newSourceOfHarness(t)
	proj := filepath.Join(t.TempDir(), "proj")
	writeSourceOfProject(t, proj, "snap-v1", 3, "7m")
	recorded := captureSourceOfFixture(t, database, h.store, proj, "python train.py")

	draftID, err := db.RecordDraftJob(database, "", proj, "python train.py", "draft", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, draftID, &db.JobMetadata{Source: recorded}); err != nil {
		t.Fatal(err)
	}
	// A placed job whose attempt carries no source record of its own; only
	// the job row holds submission metadata. (SetJobMetadata would write the
	// latest attempt, so the rows are shaped directly.)
	placedID, err := db.RecordQueued(database, "host-alpha", proj, "python train.py", "placed")
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(&db.JobMetadata{Source: recorded})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET job_metadata = ? WHERE id = ?`, string(encoded), placedID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = NULL WHERE job_id = ?`, placedID); err != nil {
		t.Fatal(err)
	}
	baseline := jobCount(t, database)
	database.Close()

	for _, tc := range []struct {
		name    string
		jobID   int64
		attempt string
		wantErr string
	}{
		{name: "unplaced default", jobID: draftID},
		{name: "attempt default falls back to job record", jobID: placedID},
		{name: "unplaced positive selector", jobID: draftID, attempt: "1", wantErr: "has no attempts"},
		{name: "positive selector without attempt record", jobID: placedID, attempt: "1", wantErr: "no recorded immutable source closure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.begin(t)
			runDraft = true
			runSourceOfRaw = ids.FormatJobID(tc.jobID)
			runSourceAttemptRaw = tc.attempt
			out, err := runSourceOfCommand(t, "python train.py")
			readDB := openSourceOfDB(t)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q\n%s", err, tc.wantErr, out)
				}
				if got := jobCount(t, readDB); got != baseline {
					t.Fatalf("refusal admitted a job: %d jobs, want %d", got, baseline)
				}
				return
			}
			if err != nil {
				t.Fatalf("runRun: %v\n%s", err, out)
			}
			baseline++
			job := latestJob(t, readDB)
			origin := job.Metadata.Source.ReusedFrom
			if origin == nil || *origin != (db.JobSourceReuseMetadata{JobID: tc.jobID}) {
				t.Fatalf("reused_from = %+v, want job %d with zero attempt", origin, tc.jobID)
			}
			if !reflect.DeepEqual(job.Metadata.Source.Pin, recorded.Pin) || job.Metadata.Source.Execution != nil {
				t.Fatalf("source = %+v, want recorded pin without execution", job.Metadata.Source)
			}
			resetSourceFlags(t)
			var text bytes.Buffer
			inspect := &cobra.Command{}
			inspect.SetOut(&text)
			if err := runSourceInspect(inspect, []string{ids.FormatJobID(job.ID)}); err != nil {
				t.Fatalf("source inspect: %v", err)
			}
			if want := "Reused from:        " + ids.FormatJobID(tc.jobID) + " (submitted record)"; !strings.Contains(text.String(), want) {
				t.Fatalf("inspect text missing %q:\n%s", want, text.String())
			}
		})
	}
}

// sourceOfInvocation is the flag state a refusal case submits with; it is
// applied after run globals are reset.
type sourceOfInvocation struct {
	sourceOf string
	attempt  string
	dir      string
	inputs   []string
	edge     bool
}

// Every refusal happens before admission, creates no job, leaves no view
// behind, and never falls back to capturing the current tree.
func TestRunSourceOfRefusesBeforeAdmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wantErr string
		setup   func(t *testing.T, h *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation
	}{
		{name: "attempt without source-of", wantErr: "--source-attempt requires --source-of", setup: func(t *testing.T, _ *sourceOfHarness, _ *sql.DB, _ *db.JobSourceMetadata, _ string) sourceOfInvocation {
			return sourceOfInvocation{attempt: "2"}
		}},
		{name: "negative attempt", wantErr: "--source-attempt must be >= 0", setup: func(t *testing.T, _ *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", good)), attempt: "-1"}
		}},
		{name: "non-numeric attempt", wantErr: "invalid --source-attempt", setup: func(t *testing.T, _ *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", good)), attempt: "latest"}
		}},
		{name: "invalid job id", wantErr: "invalid --source-of job ID", setup: func(t *testing.T, _ *sourceOfHarness, _ *sql.DB, _ *db.JobSourceMetadata, _ string) sourceOfInvocation {
			return sourceOfInvocation{sourceOf: "not-a-job"}
		}},
		{name: "missing job", wantErr: "wj987654", setup: func(t *testing.T, _ *sourceOfHarness, _ *sql.DB, _ *db.JobSourceMetadata, _ string) sourceOfInvocation {
			return sourceOfInvocation{sourceOf: "wj987654"}
		}},
		{name: "missing historical attempt", wantErr: "has no attempt #7", setup: func(t *testing.T, _ *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", good)), attempt: "7"}
		}},
		{name: "legacy unpinned record", wantErr: "no recorded immutable source closure", setup: func(t *testing.T, _ *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			legacy := &db.JobSourceMetadata{Hash: good.Hash, Roots: good.Roots}
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", legacy))}
		}},
		{name: "root without hash despite verified execution", wantErr: "incomplete immutable source closure", setup: func(t *testing.T, _ *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			broken := withVerifiedExecution(good)
			broken.Pin = &db.JobSourcePinMetadata{Hash: good.Pin.Hash, Roots: slices.Clone(good.Pin.Roots)}
			broken.Pin.Roots[0].Hash = ""
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", broken))}
		}},
		{name: "manifest hash not identifying roots", wantErr: "does not identify its recorded roots", setup: func(t *testing.T, _ *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			forged := strings.Repeat("a", 64)
			broken := &db.JobSourceMetadata{Hash: forged, Pin: &db.JobSourcePinMetadata{Hash: forged, Roots: slices.Clone(good.Pin.Roots)}}
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", broken))}
		}},
		{name: "missing root object", wantErr: "fetch pinned source root", setup: func(t *testing.T, h *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			for _, root := range good.Pin.Roots {
				delete(h.store.objects, root.R2Key)
			}
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", good))}
		}},
		{name: "root object with different canonical identity", wantErr: "canonical tar SHA-256", setup: func(t *testing.T, h *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			other, _ := buildSourceOfArchive(t, []sourceOfTarEntry{{name: "train.py", body: "print('substituted')\n"}})
			h.store.objects[good.Pin.Roots[0].R2Key] = other
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", good))}
		}},
		{name: "conflicting directory", wantErr: "conflicts with --source-of", setup: func(t *testing.T, _ *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", good)), dir: t.TempDir()}
		}},
		{name: "local input absent from closure", wantErr: "local inputs must already be in the reused closure", setup: func(t *testing.T, _ *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			// The current tree has the file; the closure does not.
			if err := os.WriteFile(filepath.Join(proj, "fresh-data.txt"), []byte("current only\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", good)), inputs: []string{"local:fresh-data.txt"}}
		}},
		{name: "edge submission", wantErr: "--source-of requires a hub", setup: func(t *testing.T, _ *sourceOfHarness, database *sql.DB, good *db.JobSourceMetadata, proj string) sourceOfInvocation {
			return sourceOfInvocation{sourceOf: ids.FormatJobID(recordSourceJob(t, database, proj, "python train.py", "", good)), edge: true}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			h := newSourceOfHarness(t)
			proj := filepath.Join(t.TempDir(), "proj")
			writeSourceOfProject(t, proj, "snap-v1", 3, "7m")
			good := captureSourceOfFixture(t, database, h.store, proj, "python train.py")
			inv := tc.setup(t, h, database, good, proj)
			baseline := jobCount(t, database)
			database.Close()

			h.begin(t)
			runHost = "host-alpha"
			runNoSync = true
			runSourceOfRaw = inv.sourceOf
			runSourceAttemptRaw = inv.attempt
			runDir = inv.dir
			if inv.edge {
				activeEdgeSubmit = &edge.Runtime{Role: "edge"}
			}
			out, err := runSourceOfCommandWithInputs(t, inv.inputs, "python train.py")
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want %q\n%s", err, tc.wantErr, out)
			}
			if len(h.pinCalls) != 0 {
				t.Fatalf("refusal fell back to capturing the current tree: %v", h.pinCalls)
			}
			if got := jobCount(t, openSourceOfDB(t)); got != baseline {
				t.Fatalf("refusal admitted a job: %d jobs, want %d", got, baseline)
			}
			h.assertViewCleaned(t)
		})
	}
}

// Blobs that submit-time inspection may read are downloaded and verified;
// opaque data blobs are only confirmed present. The recorded working tree
// need not exist at all. A missing opaque blob or a corrupt metadata blob
// refuses before admission.
func TestRunSourceOfBlobsAreVerifiedWithoutNeedlessDownloads(t *testing.T) {
	database := db.SetupTestDB(t)
	h := newSourceOfHarness(t)
	script := "# /// script\n# [tool.weft]\n# cpu-cores = 2\n# tags = [\"from-blob\"]\n# ///\nprint('blob')\n"
	closure := manualSourceOfClosure(t, h.store, manualSourceOfRoot{
		basename: "proj",
		entries: []sourceOfTarEntry{
			{name: ".weft.toml", body: "[outputs]\ndirs = [\"blob-out/\"]\n"},
			{name: "alias.py", link: "scripts/train.py"},
		},
		blobs: map[string]string{
			"scripts/train.py":          script,
			"weights/model.safetensors": "opaque weights\n",
		},
	})
	var scriptBlob, weightsBlob dataplane.SourceBlob
	for _, blob := range closure.Pin.Roots[0].Blobs {
		switch blob.RelPath {
		case "scripts/train.py":
			scriptBlob = blob
		case "weights/model.safetensors":
			weightsBlob = blob
		}
	}
	gone := filepath.Join(t.TempDir(), "gone", "proj")
	srcID := recordSourceJob(t, database, gone, "python scripts/train.py", "blob-proj", closure)
	pristine := make(map[string][]byte, len(h.store.objects))
	for key, value := range h.store.objects {
		pristine[key] = value
	}
	baseline := jobCount(t, database)
	database.Close()

	for _, tc := range []struct {
		name    string
		mutate  func(objects map[string][]byte)
		wantErr string
		inputs  []string
	}{
		{name: "metadata blob read, opaque blob confirmed"},
		{name: "declared opaque local input remains available", inputs: []string{"local:weights/model.safetensors"}},
		{name: "missing opaque blob", wantErr: "is missing from R2 key", mutate: func(objects map[string][]byte) { delete(objects, weightsBlob.R2Key) }},
		{name: "corrupt metadata blob", wantErr: "has SHA-256", mutate: func(objects map[string][]byte) { objects[scriptBlob.R2Key] = []byte("print('swapped')\n") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.store.objects = make(map[string][]byte, len(pristine))
			for key, value := range pristine {
				h.store.objects[key] = value
			}
			if tc.mutate != nil {
				tc.mutate(h.store.objects)
			}
			h.begin(t)
			runHost = "host-alpha"
			runNoSync = true
			runSourceOfRaw = ids.FormatJobID(srcID)
			out, err := runSourceOfCommandWithInputs(t, tc.inputs, "python scripts/train.py")
			readDB := openSourceOfDB(t)
			h.assertViewCleaned(t)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q\n%s", err, tc.wantErr, out)
				}
				if got := jobCount(t, readDB); got != baseline {
					t.Fatalf("refusal admitted a job: %d jobs, want %d", got, baseline)
				}
				return
			}
			if err != nil {
				t.Fatalf("runRun: %v\n%s", err, out)
			}
			baseline++
			if got, want := slices.Contains(h.store.fetched(), weightsBlob.R2Key), len(tc.inputs) != 0; got != want {
				t.Fatalf("opaque blob download = %v, want %v for declared inputs %v", got, want, tc.inputs)
			}
			if !slices.Contains(h.store.checked(), weightsBlob.R2Key) {
				t.Fatalf("opaque blob presence was not confirmed: %v", h.store.checked())
			}
			if !slices.Contains(h.store.fetched(), scriptBlob.R2Key) {
				t.Fatalf("metadata blob was not read: %v", h.store.fetched())
			}
			job := latestJob(t, readDB)
			if job.WorkingDir != gone || !slices.Contains(job.Tags, "from-blob") || job.RequestedCPUCores() != 2 {
				t.Fatalf("job = dir %q tags %v cores %d, want blob-derived metadata", job.WorkingDir, job.Tags, job.RequestedCPUCores())
			}
			if !reflect.DeepEqual(job.OutputDirs, []string{"blob-out/"}) || !reflect.DeepEqual(job.Metadata.Source.Pin, closure.Pin) {
				t.Fatalf("job outputs %v pin %+v, want closure-derived values", job.OutputDirs, job.Metadata.Source.Pin)
			}
		})
	}
}

// A symlink chain that is lexically in-root but physically resolves outside
// its root is refused rather than letting inspection read outside the view.
func TestRunSourceOfRejectsSymlinksResolvingOutsideRoot(t *testing.T) {
	database := db.SetupTestDB(t)
	h := newSourceOfHarness(t)
	closure := manualSourceOfClosure(t, h.store, manualSourceOfRoot{
		basename: "proj",
		entries: []sourceOfTarEntry{
			{name: "train.py", body: "print('ok')\n"},
			{name: "a", link: "."},
			{name: "a/b", link: "."},
			// Lexically "archives" inside the root; physically two levels up.
			{name: "a/b/e", link: "../../archives"},
		},
	})
	srcID := recordSourceJob(t, database, filepath.Join(t.TempDir(), "proj"), "python train.py", "", closure)
	baseline := jobCount(t, database)
	database.Close()

	h.begin(t)
	runHost = "host-alpha"
	runNoSync = true
	runSourceOfRaw = ids.FormatJobID(srcID)
	out, err := runSourceOfCommand(t, "python train.py")
	if err == nil || !strings.Contains(err.Error(), "resolves outside its root") {
		t.Fatalf("err = %v, want symlink containment refusal\n%s", err, out)
	}
	if got := jobCount(t, openSourceOfDB(t)); got != baseline {
		t.Fatalf("refusal admitted a job: %d jobs, want %d", got, baseline)
	}
	h.assertViewCleaned(t)
}
