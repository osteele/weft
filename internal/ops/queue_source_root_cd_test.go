package ops

import (
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/r2"
)

func shquoteSourceRoot(p string) string {
	return "'" + strings.ReplaceAll(p, "'", "'\"'\"'") + "'"
}

func writeSourceRootProbeTree(t *testing.T, dir, marker string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	script := "#!/bin/bash\nprintf '" + marker + "' > whoami.txt\n"
	if err := os.WriteFile(filepath.Join(dir, "train.sh"), []byte(script), 0o755); err != nil {
		t.Fatalf("write train.sh in %s: %v", dir, err)
	}
}

func runSourceRootProbe(t *testing.T, dir, command string) {
	t.Helper()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skipf("bash unavailable: %v", err)
	}
	cmd := exec.CommandContext(t.Context(), "bash", "-c", command)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bash -c %q in %s: %v\n%s", command, dir, err, out)
	}
}

func readSourceRootProbeMarker(t *testing.T, dir string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "whoami.txt"))
	if err != nil {
		t.Fatalf("read whoami.txt in %s: %v", dir, err)
	}
	return strings.TrimSpace(string(data))
}

func assertNoSourceRootProbeMarker(t *testing.T, dir string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, "whoami.txt")); err == nil {
		t.Fatalf("whoami.txt unexpectedly exists in %s", dir)
	} else if !os.IsNotExist(err) {
		t.Fatalf("stat whoami.txt in %s: %v", dir, err)
	}
}

func recordSourceRootProbeJob(t *testing.T, database *sql.DB, pinned bool, workingDir, command string) *db.Job {
	t.Helper()
	var metadata *db.JobMetadata
	if pinned {
		metadata = &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{
			Hash:  strings.Repeat("a", 64),
			Roots: []db.JobSourcePinRootMetadata{{MountBasename: "probe", Hash: strings.Repeat("b", 64), R2Key: "sources/probe.tar.gz"}},
		}}}
	}
	id, err := RecordQueuedJob(database, QueueJobParams{
		Host:       "host-alpha",
		WorkingDir: workingDir,
		Command:    command,
		Metadata:   metadata,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobBackend(database, id, db.BackendQueueRunner); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

// Pinned queue entries execute the materialization's bytes rather than the
// mutable directory named by a redundant cd prefix.
func TestQueueAdmissionStripsRedundantSourceRootCd(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	base := t.TempDir()
	original := filepath.Join(base, "original && source")
	materialized := filepath.Join(base, "runtime-root")
	writeSourceRootProbeTree(t, original, "original")
	writeSourceRootProbeTree(t, materialized, "pinned")

	job := recordSourceRootProbeJob(t, database, true, original,
		"cd "+shquoteSourceRoot(original)+" && bash train.sh")
	if err := appendJobToQueueWithSourceManifest(database, job, time.Second, "", "", nil,
		&opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersion},
		func() (*r2.Client, error) {
			t.Fatal("pinned job without producer needs initialized an R2 client")
			return nil, nil
		}); err != nil {
		t.Fatal(err)
	}

	adds := r2QueueAdds(t, store)
	if len(adds) != 1 {
		t.Fatalf("published %d queue entries, want 1", len(adds))
	}

	runSourceRootProbe(t, materialized, adds[0].Cmd)
	if marker := readSourceRootProbeMarker(t, materialized); marker != "pinned" {
		t.Fatalf("executed bytes came from %q tree, want the pinned materialization", marker)
	}
	assertNoSourceRootProbeMarker(t, original)
}

// Unpinned rows keep the shared-tree compatibility path, where the recorded
// working directory is the directory execution starts in; their recorded
// commands are emitted unchanged.
func TestQueueAdmissionKeepsUnpinnedRecordedCommand(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	base := t.TempDir()
	original := filepath.Join(base, "legacy-project")
	materialized := filepath.Join(base, "unrelated-root")
	writeSourceRootProbeTree(t, original, "legacy")
	writeSourceRootProbeTree(t, materialized, "unrelated")
	command := "cd " + shquoteSourceRoot(original) + " && bash train.sh"

	job := recordSourceRootProbeJob(t, database, false, original, command)
	if err := appendJobToQueueWithSourceManifest(database, job, time.Second, "", "", nil,
		&opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersion},
		func() (*r2.Client, error) { return nil, errors.New("unexpected R2 client") }); err != nil {
		t.Fatal(err)
	}

	adds := r2QueueAdds(t, store)
	if len(adds) != 1 {
		t.Fatalf("published %d queue entries, want 1", len(adds))
	}
	if adds[0].Cmd != command {
		t.Fatalf("queue entry command = %q, want %q unchanged", adds[0].Cmd, command)
	}
	runSourceRootProbe(t, materialized, adds[0].Cmd)
	if marker := readSourceRootProbeMarker(t, original); marker != "legacy" {
		t.Fatalf("legacy command executed %q bytes", marker)
	}
	assertNoSourceRootProbeMarker(t, materialized)
}

// Queue-entry rebuilds (describe edits, deferred updates, requeues) must
// reproduce the admitted command shape: the redundant prefix is dropped again
// for pinned jobs, and the rebuilt command runs the materialization's bytes.
func TestQueueRebuildStripsRedundantSourceRootCd(t *testing.T) {
	database := db.SetupTestDB(t)
	base := t.TempDir()
	original := filepath.Join(base, "original && source")
	materialized := filepath.Join(base, "runtime-root")
	writeSourceRootProbeTree(t, original, "original")
	writeSourceRootProbeTree(t, materialized, "pinned")

	job := recordSourceRootProbeJob(t, database, true, original,
		"cd "+shquoteSourceRoot(original)+" && bash train.sh")
	entry, err := queueEntryForJob(database, job, nil, "")
	if err != nil {
		t.Fatal(err)
	}

	runSourceRootProbe(t, materialized, entry.Command)
	if marker := readSourceRootProbeMarker(t, materialized); marker != "pinned" {
		t.Fatalf("executed bytes came from %q tree, want the pinned materialization", marker)
	}
	assertNoSourceRootProbeMarker(t, original)

	// A deliberately different cd target survives the rebuild verbatim.
	other := filepath.Join(base, "deliberate")
	writeSourceRootProbeTree(t, other, "deliberate")
	deliberate := recordSourceRootProbeJob(t, database, true, original,
		"cd "+shquoteSourceRoot(other)+" && bash train.sh")
	deliberateEntry, err := queueEntryForJob(database, deliberate, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	want := "cd " + shquoteSourceRoot(other) + " && bash train.sh"
	if deliberateEntry.Command != want {
		t.Fatalf("rebuilt entry command = %q, want %q unchanged", deliberateEntry.Command, want)
	}
	runSourceRootProbe(t, materialized, deliberateEntry.Command)
	if marker := readSourceRootProbeMarker(t, other); marker != "deliberate" {
		t.Fatalf("deliberate command executed %q bytes", marker)
	}

	// A legacy unpinned row keeps its recorded command.
	legacy := recordSourceRootProbeJob(t, database, false, original, want)
	legacyEntry, err := queueEntryForJob(database, legacy, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if legacyEntry.Command != want {
		t.Fatalf("legacy rebuilt entry command = %q, want %q unchanged", legacyEntry.Command, want)
	}
}
