package cmd

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
)

func runCdShquote(p string) string {
	return "'" + strings.ReplaceAll(p, "'", "'\"'\"'") + "'"
}

func writeRunCdProbeTree(t *testing.T, dir, marker string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	script := "#!/bin/bash\nprintf '" + marker + "' > whoami.txt\n"
	if err := os.WriteFile(filepath.Join(dir, "train.sh"), []byte(script), 0o755); err != nil {
		t.Fatalf("write train.sh in %s: %v", dir, err)
	}
}

func runRunCdProbeShell(t *testing.T, dir, command string) {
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

func readRunCdProbeMarker(t *testing.T, dir string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "whoami.txt"))
	if err != nil {
		t.Fatalf("read whoami.txt in %s: %v", dir, err)
	}
	return strings.TrimSpace(string(data))
}

// Explicit, inherited and reused working directories must keep the command
// inside its source materialization without overriding deliberate cd targets.
func TestRunRunStripsRedundantSourceRootCdPrefix(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	base := t.TempDir()
	original := filepath.Join(base, "original-project")
	materialized := filepath.Join(base, "materialized")
	other := filepath.Join(base, "deliberate")
	writeRunCdProbeTree(t, original, "original")
	writeRunCdProbeTree(t, materialized, "materialized")
	writeRunCdProbeTree(t, other, "deliberate")

	// Redundant prefix with an inherited/explicit directory: stripped.
	resetRunGlobals(t)
	runDraft = true
	runDir = original
	var out bytes.Buffer
	cmd := newRunTestCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	if err := runRun(cmd, []string{"cd " + runCdShquote(original) + " && bash train.sh"}); err != nil {
		t.Fatalf("submit redundant-prefix job: %v\noutput:\n%s", err, out.String())
	}

	// Deliberately different cd target: preserved verbatim.
	resetRunGlobals(t)
	runDraft = true
	runDir = original
	out.Reset()
	cmd = newRunTestCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	deliberate := "cd " + runCdShquote(other) + " && bash train.sh"
	if err := runRun(cmd, []string{deliberate}); err != nil {
		t.Fatalf("submit deliberate-cd job: %v\noutput:\n%s", err, out.String())
	}

	// No --directory: the cd prefix still selects the recorded directory
	// (existing behavior, unchanged).
	resetRunGlobals(t)
	runDraft = true
	out.Reset()
	cmd = newRunTestCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	noDirTarget := filepath.Join(base, "no-dir")
	writeRunCdProbeTree(t, noDirTarget, "no-dir")
	if err := runRun(cmd, []string{"cd " + runCdShquote(noDirTarget) + " && bash train.sh"}); err != nil {
		t.Fatalf("submit cd-selects-directory job: %v\noutput:\n%s", err, out.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()

	stripped, err := db.GetJobByID(readDB, 1)
	if err != nil {
		t.Fatalf("load job 1: %v", err)
	}
	if stripped.Command != "bash train.sh" {
		t.Fatalf("recorded command = %q, want %q", stripped.Command, "bash train.sh")
	}
	if stripped.WorkingDir != original {
		t.Fatalf("recorded working dir = %q, want %q", stripped.WorkingDir, original)
	}

	kept, err := db.GetJobByID(readDB, 2)
	if err != nil {
		t.Fatalf("load job 2: %v", err)
	}
	if kept.Command != deliberate {
		t.Fatalf("recorded command = %q, want %q unchanged", kept.Command, deliberate)
	}

	selected, err := db.GetJobByID(readDB, 3)
	if err != nil {
		t.Fatalf("load job 3: %v", err)
	}
	if selected.Command != "bash train.sh" {
		t.Fatalf("recorded command = %q, want %q", selected.Command, "bash train.sh")
	}
	if selected.WorkingDir != noDirTarget {
		t.Fatalf("recorded working dir = %q, want %q", selected.WorkingDir, noDirTarget)
	}

	resetRunGlobals(t)
	runDraft = true
	runFromRaw = "1"
	out.Reset()
	cmd = newRunTestCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	if err := runRun(cmd, []string{"cd " + runCdShquote(original) + " && bash train.sh"}); err != nil {
		t.Fatalf("submit with inherited directory: %v\n%s", err, out.String())
	}
	fromJob, err := db.GetJobByID(readDB, 4)
	if err != nil {
		t.Fatal(err)
	}

	harness := newSourceOfHarness(t)
	if err := os.WriteFile(filepath.Join(original, ".weft.toml"), []byte("[outputs]\ndirs = []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	source := captureSourceOfFixture(t, readDB, harness.store, original, "bash train.sh")
	if err := db.SetJobMetadata(readDB, 1, &db.JobMetadata{Source: source}); err != nil {
		t.Fatal(err)
	}
	harness.begin(t)
	runDraft = true
	runSourceOfRaw = "1"
	if output, err := runSourceOfCommand(t, "cd "+runCdShquote(original)+" && bash train.sh"); err != nil {
		t.Fatalf("submit with reused directory: %v\n%s", err, output)
	}
	harness.assertViewCleaned(t)
	sourceOfJob, err := db.GetJobByID(readDB, 5)
	if err != nil {
		t.Fatal(err)
	}

	// Drift the donor after admission; every submission route must still run
	// the materialization's bytes.
	script := "#!/bin/bash\nprintf 'escaped' > whoami.txt\n"
	if err := os.WriteFile(filepath.Join(original, "train.sh"), []byte(script), 0o755); err != nil {
		t.Fatalf("drift donor tree: %v", err)
	}
	for _, job := range []*db.Job{stripped, fromJob, sourceOfJob} {
		runRunCdProbeShell(t, materialized, job.Command)
		if marker := readRunCdProbeMarker(t, materialized); marker != "materialized" {
			t.Fatalf("job %d executed bytes from %q, want source materialization", job.ID, marker)
		}
	}
	if _, err := os.Stat(filepath.Join(original, "whoami.txt")); err == nil {
		t.Fatal("recorded command executed the drifted donor tree")
	} else if !os.IsNotExist(err) {
		t.Fatalf("stat whoami.txt in %s: %v", original, err)
	}
}
