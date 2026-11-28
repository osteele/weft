package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
)

// Legacy retirement is exercised on synthetic private fixtures under an
// isolated HOME: a runtime root prepared before generation fencing (no
// generation record), an archive of its non-venv sources, and the runner
// queue state that could hold it.

type legacyRuntimeFixture struct {
	jobID    int64
	root     string
	identity string
	archive  string
	sha256   string
	queueDir string
	external string
}

var legacyRuntimeFiles = map[string]string{
	"run.py":           "print('legacy')\n",
	"results/out.json": "{\"value\": 1}\n",
}

// writeLegacyRuntimeTree lays out source/project with restrictive
// directories, a relative and an external symlink, and an unarchived venv.
func writeLegacyRuntimeTree(root, external string) error {
	project := filepath.Join(root, "source", "project")
	for rel, content := range legacyRuntimeFiles {
		path := filepath.Join(project, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			return err
		}
	}
	if err := os.Symlink("run.py", filepath.Join(project, "entry")); err != nil {
		return err
	}
	if err := os.Symlink(external, filepath.Join(project, "original")); err != nil {
		return err
	}
	venv := filepath.Join(project, ".venv", "lib")
	if err := os.MkdirAll(venv, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(venv, "site.py"), []byte("regenerable"), 0o644); err != nil {
		return err
	}
	if err := os.Chmod(filepath.Join(project, "results"), 0o500); err != nil {
		return err
	}
	return os.Chmod(project, 0o555)
}

func writeLegacyArchive(t *testing.T, path, external string) string {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	add := func(hdr *tar.Header, body string) {
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if body != "" {
			if _, err := tw.Write([]byte(body)); err != nil {
				t.Fatal(err)
			}
		}
	}
	add(&tar.Header{Name: "./", Typeflag: tar.TypeDir, Mode: 0o755}, "")
	add(&tar.Header{Name: "./results/", Typeflag: tar.TypeDir, Mode: 0o500}, "")
	for _, rel := range []string{"run.py", "results/out.json"} {
		content := legacyRuntimeFiles[rel]
		add(&tar.Header{Name: "./" + rel, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(content))}, content)
	}
	add(&tar.Header{Name: "./entry", Typeflag: tar.TypeSymlink, Linkname: "run.py"}, "")
	add(&tar.Header{Name: "./original", Typeflag: tar.TypeSymlink, Linkname: external}, "")
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

func newLegacyRuntimeFixture(t *testing.T, jobID int64) legacyRuntimeFixture {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	restoreRemovable(t, home)
	prevMarkers := supervisorMarkerDir
	supervisorMarkerDir = t.TempDir()
	t.Cleanup(func() { supervisorMarkerDir = prevMarkers })

	external := filepath.Join(t.TempDir(), "original-checkout.txt")
	if err := os.WriteFile(external, []byte("original checkout"), 0o444); err != nil {
		t.Fatal(err)
	}
	root := runner.PerJobRuntimeRoot(jobID)
	if err := writeLegacyRuntimeTree(root, external); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), "runtime.tar.gz")
	sum := writeLegacyArchive(t, archive, external)
	queueDir := runner.DefaultConfig().QueueDir
	if err := os.MkdirAll(queueDir, 0o755); err != nil {
		t.Fatal(err)
	}
	return legacyRuntimeFixture{
		jobID: jobID, root: root, identity: legacyRootIdentity(t, root),
		archive: archive, sha256: sum, queueDir: queueDir, external: external,
	}
}

func legacyRootIdentity(t *testing.T, root string) string {
	t.Helper()
	info, err := os.Lstat(root)
	if err != nil {
		t.Fatal(err)
	}
	st := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%d:%d", uint64(st.Dev), st.Ino)
}

func (f legacyRuntimeFixture) args(extra ...string) []string {
	return append([]string{
		"--job", strconv.FormatInt(f.jobID, 10),
		"--root-identity", f.identity,
		"--archive", f.archive,
		"--archive-sha256", f.sha256,
		"--archive-base", "source/project",
		"--exclude", "source/project/.venv",
	}, extra...)
}

func (f legacyRuntimeFixture) assertIntact(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(f.root, "source", "project", "results", "out.json"))
	if err != nil || string(data) != legacyRuntimeFiles["results/out.json"] {
		t.Fatalf("refused retirement changed the legacy tree: %q, %v", data, err)
	}
	if info, err := os.Lstat(filepath.Join(f.root, "source", "project")); err != nil || info.Mode().Perm() != 0o555 {
		t.Fatalf("refused retirement changed a directory mode: %v, %v", info, err)
	}
	if _, ok, err := runner.ReadRuntimeGeneration(f.jobID); ok || err != nil {
		t.Fatalf("refused retirement wrote a generation record: ok=%v err=%v", ok, err)
	}
}

func runRetire(t *testing.T, args []string) (runtimeRetireReport, error) {
	t.Helper()
	var out bytes.Buffer
	err := runRuntimeRetire(args, &out)
	var report runtimeRetireReport
	if err == nil {
		if decodeErr := json.Unmarshal(out.Bytes(), &report); decodeErr != nil {
			t.Fatalf("decode report %q: %v", out.String(), decodeErr)
		}
	}
	return report, err
}

func TestRuntimeRetireEmptyTreeIsKnownEmptyNotUnverified(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	prevMarkers := supervisorMarkerDir
	supervisorMarkerDir = t.TempDir()
	t.Cleanup(func() { supervisorMarkerDir = prevMarkers })
	const jobID = int64(930020)
	root := runner.PerJobRuntimeRoot(jobID)
	project := filepath.Join(root, "source", "project")
	if err := os.MkdirAll(project, 0o755); err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	for _, name := range []string{".", "source", "source/project"} {
		if err := writer.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeDir, Mode: 0o755}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	archivePath := filepath.Join(t.TempDir(), "empty-runtime.tar")
	if err := os.WriteFile(archivePath, archive.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	sha := sha256.Sum256(archive.Bytes())
	args := []string{"--job", strconv.FormatInt(jobID, 10), "--root-identity", legacyRootIdentity(t, root),
		"--archive", archivePath, "--archive-sha256", hex.EncodeToString(sha[:])}
	report, err := runRetire(t, args)
	if err != nil {
		t.Fatalf("verify known-empty runtime: %v", err)
	}
	if report.Applied {
		t.Fatal("verification deleted the empty runtime")
	}
	if _, err := os.Stat(project); err != nil {
		t.Fatalf("verification changed the empty directory structure: %v", err)
	}
	report, err = runRetire(t, append(args, "--apply"))
	if err != nil {
		t.Fatalf("retire known-empty runtime: %v", err)
	}
	if !report.Applied || report.VerifiedFiles != 0 || report.VerifiedBytes != 0 {
		t.Fatalf("empty-runtime retirement report = %+v", report)
	}
	assertTreeGone(t, root)
	if _, ok, err := runner.ReadRuntimeGeneration(jobID); ok || err != nil {
		t.Fatalf("retirement invented attempt ownership: ok=%v err=%v", ok, err)
	}
}

// Without --apply the archived legacy root is verified and left alone; with
// --apply exactly that root is removed, its restrictive directories included,
// without inventing a generation record and without touching the original
// behind a symlink.
func TestRuntimeRetireVerifiesThenRemovesArchivedLegacyRoot(t *testing.T) {
	f := newLegacyRuntimeFixture(t, 930001)

	report, err := runRetire(t, f.args())
	if err != nil {
		t.Fatalf("verification: %v", err)
	}
	if report.Applied || report.VerifiedFiles != len(legacyRuntimeFiles) || report.VerifiedSymlinks != 2 {
		t.Fatalf("verification report = %+v", report)
	}
	f.assertIntact(t)

	report, err = runRetire(t, f.args("--apply"))
	if err != nil {
		t.Fatalf("retirement: %v", err)
	}
	if !report.Applied {
		t.Fatalf("retirement report = %+v", report)
	}
	assertTreeGone(t, f.root)
	if _, ok, err := runner.ReadRuntimeGeneration(f.jobID); ok || err != nil {
		t.Fatalf("retirement wrote a generation record: ok=%v err=%v", ok, err)
	}
	if data, err := os.ReadFile(f.external); err != nil || string(data) != "original checkout" {
		t.Fatalf("original behind a symlink changed: %q, %v", data, err)
	}
}

func TestRuntimeRetireCompletedQueuePayloads(t *testing.T) {
	cases := []struct {
		name         string
		queuedRun    int64
		completedRun int64
		exitCode     int
		dependent    bool
		hold         string
		allow        bool
	}{
		{name: "completed-owner", queuedRun: 41, completedRun: 41, allow: true},
		{name: "failed-owner", queuedRun: 41, completedRun: 41, exitCode: 1, allow: true},
		{name: "completed-dependent", queuedRun: 41, completedRun: 41, dependent: true, allow: true},
		{name: "newer-queued-attempt", queuedRun: 42, completedRun: 41},
		{name: "legacy-unbound-attempt"},
		{name: "pending-owner", queuedRun: 41, completedRun: 41, hold: "pending"},
		{name: "running-owner", queuedRun: 41, completedRun: 41, hold: "running"},
		{name: "current-owner", queuedRun: 41, completedRun: 41, hold: "current"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newLegacyRuntimeFixture(t, 930007)
			queuedID := f.jobID
			if tc.dependent {
				queuedID++
			}
			writeQueuedJob(t, f.queueDir, &opsqueue.CommandJob{
				ID: queuedID, RunID: tc.queuedRun, Dir: filepath.Join(f.root, "source", "project"), Cmd: "true",
			})
			logDir := runner.DefaultConfig().LogDir
			if err := os.MkdirAll(logDir, 0o755); err != nil {
				t.Fatal(err)
			}
			completion := fmt.Sprintf("{\"run_id\":%d,\"end_time\":123,\"exit_code\":%d}", tc.completedRun, tc.exitCode)
			if err := os.WriteFile(filepath.Join(logDir, fmt.Sprintf("%d.completion.json", queuedID)), []byte(completion), 0o644); err != nil {
				t.Fatal(err)
			}
			state := runner.NewState()
			switch tc.hold {
			case "pending":
				state.AddPending(queuedID)
			case "running":
				state.AddRunning(strconv.FormatInt(queuedID, 10), runner.RunningJobState{RunID: tc.queuedRun, StartedAt: 1})
			case "current":
				state.Current = &queuedID
			}
			if err := state.Save(filepath.Join(f.queueDir, opsqueue.StateFileName())); err != nil {
				t.Fatal(err)
			}
			report, err := runRetire(t, f.args("--apply"))
			if !tc.allow {
				if err == nil {
					t.Fatal("retired runtime without confirmed terminal queue ownership")
				}
				f.assertIntact(t)
				return
			}
			if err != nil {
				t.Fatalf("confirmed terminal payload blocked archived runtime retirement: %v", err)
			}
			if !report.Applied || report.State != "retired" {
				t.Fatalf("retirement did not apply: %+v", report)
			}
			if _, err := os.Lstat(f.root); !os.IsNotExist(err) {
				t.Fatalf("retired root remains or cannot be checked: %v", err)
			}
		})
	}
}

func TestRuntimeRetireRefusesWithoutProofOrWithHolds(t *testing.T) {
	cases := map[string]func(t *testing.T, f *legacyRuntimeFixture){
		"changed-root-identity": func(t *testing.T, f *legacyRuntimeFixture) {
			aside := f.root + ".aside"
			if err := os.Rename(f.root, aside); err != nil {
				t.Fatal(err)
			}
			if err := writeLegacyRuntimeTree(f.root, f.external); err != nil {
				t.Fatal(err)
			}
		},
		"archive-hash-mismatch": func(t *testing.T, f *legacyRuntimeFixture) {
			f.sha256 = hex.EncodeToString(make([]byte, sha256.Size))
		},
		"bytes-differ-from-archive": func(t *testing.T, f *legacyRuntimeFixture) {
			path := filepath.Join(f.root, "source", "project", "run.py")
			if err := os.WriteFile(path, []byte("print('edited')\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
		"unarchived-file-outside-base": func(t *testing.T, f *legacyRuntimeFixture) {
			path := filepath.Join(f.root, "source", "agent-execution", "state.json")
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte("{}"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
		"owned-generation": func(t *testing.T, f *legacyRuntimeFixture) {
			if err := runner.PrepareRuntimeGeneration(f.jobID, 61001, func() error {
				return writeLegacyRuntimeTree(f.root, f.external)
			}); err != nil {
				t.Fatal(err)
			}
		},
		"pending-attempt": func(t *testing.T, f *legacyRuntimeFixture) {
			state := runner.NewState()
			state.AddPending(f.jobID)
			if err := state.Save(filepath.Join(f.queueDir, opsqueue.StateFileName())); err != nil {
				t.Fatal(err)
			}
		},
		"running-attempt": func(t *testing.T, f *legacyRuntimeFixture) {
			state := runner.NewState()
			state.AddRunning(strconv.FormatInt(f.jobID, 10), runner.RunningJobState{RunID: 1, StartedAt: 1})
			if err := state.Save(filepath.Join(f.queueDir, opsqueue.StateFileName())); err != nil {
				t.Fatal(err)
			}
		},
		"unreadable-runner-state": func(t *testing.T, f *legacyRuntimeFixture) {
			if err := os.WriteFile(filepath.Join(f.queueDir, opsqueue.StateFileName()), []byte("{"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
		"queued-job": func(t *testing.T, f *legacyRuntimeFixture) {
			writeQueuedJob(t, f.queueDir, &opsqueue.CommandJob{ID: f.jobID, RunID: 2, Dir: t.TempDir(), Cmd: "true"})
		},
		"dependent-job-inside-root": func(t *testing.T, f *legacyRuntimeFixture) {
			writeQueuedJob(t, f.queueDir, &opsqueue.CommandJob{
				ID: f.jobID + 1, RunID: 3, Dir: filepath.Join(f.root, "source", "project"), Cmd: "true",
			})
		},
		"incomplete-publication": func(t *testing.T, f *legacyRuntimeFixture) {
			writeLegacyDescriptor(t, publicationDescriptor{
				Version: publicationDescriptorVersion, Stage: publicationRequiredArtifacts,
				JobID: f.jobID, RunID: 61002, WorkDir: filepath.Join(f.root, "source", "project"),
			})
		},
		"hedge-retention": func(t *testing.T, f *legacyRuntimeFixture) {
			if err := os.WriteFile(hedgeActiveAttemptMarkerPath(f.jobID), []byte("7\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			f := newLegacyRuntimeFixture(t, 930002)
			mutate(t, &f)
			if _, err := runRetire(t, f.args("--apply")); err == nil {
				t.Fatal("retirement succeeded without positive proof and no hold")
			}
			if _, err := os.Lstat(f.root); err != nil {
				t.Fatalf("refused retirement removed the root: %v", err)
			}
			if name != "owned-generation" {
				f.assertIntact(t)
			}
		})
	}
}

// A committed publication whose only remaining obligation is the cleanup of
// a legacy tree is not a hold. Before retirement the debt stays preserved and
// visible; after retirement the next restart resolves it by confirmed
// absence, without publishing anything again.
func TestRuntimeRetireResolvesCommittedCleanupDebt(t *testing.T) {
	f := newLegacyRuntimeFixture(t, 930003)
	fakes := installRetainedPublicationFakes(t)
	const runID, scope = int64(61003), "test-legacy-debt"
	ok := runner.UploadSummary{Status: runner.UploadStatusOK}
	descriptorPath := writeLegacyDescriptorInScope(t, scope, publicationDescriptor{
		Version: publicationDescriptorVersion, Stage: publicationFinalize, R2Bucket: "bucket",
		JobID: f.jobID, RunID: runID, WorkDir: filepath.Join(f.root, "source", "project"),
		CleanupDir: f.root, CleanupPending: true, CleanupAttempts: 1, RetainedReason: "legacy tree",
		ResultsUpload:  ok,
		ArtifactResult: runner.OutputUploadResult{Status: runner.UploadStatusOK},
		OutputResult:   runner.OutputUploadResult{Status: runner.UploadStatusOK},
	})

	m0 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m0.Barrier()
	m0.Close()
	if d := assertCleanupDebt(t, scope, f.jobID, runID); d.CleanupAttempts != 2 {
		t.Fatalf("restart retry attempts = %d, want one more bounded attempt", d.CleanupAttempts)
	}
	f.assertIntact(t)

	report, err := runRetire(t, f.args("--apply"))
	if err != nil {
		t.Fatalf("retirement with a committed cleanup debt: %v", err)
	}
	if len(report.CleanupDebts) != 1 || report.CleanupDebts[0] != descriptorPath {
		t.Fatalf("report cleanup debts = %v, want %s", report.CleanupDebts, descriptorPath)
	}
	assertTreeGone(t, f.root)

	m1 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m1.Barrier()
	m1.Close()
	if _, ok := tryReadRetainedDescriptor(t, scope, f.jobID, runID); ok {
		t.Fatal("cleanup debt survived the retired tree")
	}
	fakes.mu.Lock()
	puts := len(fakes.puts)
	fakes.mu.Unlock()
	if fakes.results() != 0 || len(fakes.uploadsSnapshot()) != 0 || puts != 0 {
		t.Fatalf("resolving a cleanup-only debt published again: results=%d uploads=%d puts=%d",
			fakes.results(), len(fakes.uploadsSnapshot()), puts)
	}
}

func writeQueuedJob(t *testing.T, queueDir string, job *opsqueue.CommandJob) {
	t.Helper()
	data, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(queueDir, fmt.Sprintf("job-%d.json", job.ID)), data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func writeLegacyDescriptor(t *testing.T, d publicationDescriptor) string {
	t.Helper()
	return writeLegacyDescriptorInScope(t, "inventory", d)
}

func writeLegacyDescriptorInScope(t *testing.T, scope string, d publicationDescriptor) string {
	t.Helper()
	dir := publicationDescriptorDir(scope)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, fmt.Sprintf("%d-%d.json", d.JobID, d.RunID))
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
