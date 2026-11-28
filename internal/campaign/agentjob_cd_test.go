package campaign

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func shquote(p string) string {
	return "'" + strings.ReplaceAll(p, "'", "'\"'\"'") + "'"
}

func writeAgentJobProbeTree(t *testing.T, dir, marker string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	script := "#!/bin/bash\nprintf '" + marker + "' > whoami.txt\n"
	if err := os.WriteFile(filepath.Join(dir, "train.sh"), []byte(script), 0o755); err != nil {
		t.Fatalf("write train.sh in %s: %v", dir, err)
	}
}

func runAgentJobProbe(t *testing.T, dir, command string) {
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

func readAgentJobProbeMarker(t *testing.T, dir string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "whoami.txt"))
	if err != nil {
		t.Fatalf("read whoami.txt in %s: %v", dir, err)
	}
	return strings.TrimSpace(string(data))
}

func assertNoAgentJobProbeMarker(t *testing.T, dir string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, "whoami.txt")); err == nil {
		t.Fatalf("whoami.txt unexpectedly exists in %s", dir)
	} else if !os.IsNotExist(err) {
		t.Fatalf("stat whoami.txt in %s: %v", dir, err)
	}
}

func launchAgentJobForProbe(t *testing.T, job *db.Job, materializedProjectDir string) cloud.AgentJob {
	t.Helper()
	runID := job.ID*10 + 1
	job.LatestRunID = &runID
	got, err := newCloudAgentJob(job, materializedProjectDir)
	if err != nil {
		t.Fatalf("build launch job: %v", err)
	}
	return got
}

func TestPinnedAgentCommandExecutesMaterializedSource(t *testing.T) {
	base := t.TempDir()
	original := filepath.Join(base, "original && source")
	materialized := filepath.Join(base, "runtime", filepath.Base(original))
	writeAgentJobProbeTree(t, original, "original")
	writeAgentJobProbeTree(t, materialized, "pinned")
	job := pinnedSourceTestJob(42, original, "sources/probe.tar.gz")
	job.Command = "cd " + shquote(original) + " && bash train.sh"

	got := launchAgentJobForProbe(t, job, materialized)
	runAgentJobProbe(t, got.Dir, got.Command)
	if marker := readAgentJobProbeMarker(t, materialized); marker != "pinned" {
		t.Fatalf("executed bytes came from %q, want pinned source", marker)
	}
	assertNoAgentJobProbeMarker(t, original)
}

func TestPinnedAgentCommandKeepsDeliberateCdTargets(t *testing.T) {
	for _, relative := range []bool{false, true} {
		name := "absolute"
		if relative {
			name = "relative"
		}
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			original := filepath.Join(base, "original")
			materialized := filepath.Join(base, "runtime", filepath.Base(original))
			target := filepath.Join(base, "deliberate-target")
			word := shquote(target)
			if relative {
				target = filepath.Join(materialized, "scripts")
				word = "scripts"
			}
			writeAgentJobProbeTree(t, original, "original")
			writeAgentJobProbeTree(t, materialized, "pinned")
			writeAgentJobProbeTree(t, target, "deliberate")
			job := pinnedSourceTestJob(9, original, "sources/probe.tar.gz")
			job.Command = "cd " + word + " && bash train.sh"
			got := launchAgentJobForProbe(t, job, materialized)
			runAgentJobProbe(t, got.Dir, got.Command)
			if marker := readAgentJobProbeMarker(t, target); marker != "deliberate" {
				t.Fatalf("executed bytes came from %q, want deliberate target", marker)
			}
			assertNoAgentJobProbeMarker(t, original)
			assertNoAgentJobProbeMarker(t, materialized)
		})
	}
}

func TestLegacyAgentCommandKeepsExistingEffectiveRootBehavior(t *testing.T) {
	base := t.TempDir()
	original := filepath.Join(base, "legacy-project")
	materialized := filepath.Join(base, "runtime", filepath.Base(original))
	writeAgentJobProbeTree(t, original, "original")
	writeAgentJobProbeTree(t, materialized, "legacy-materialization")
	job := &db.Job{ID: 7, Command: "cd " + shquote(original) + " && bash train.sh"}
	got := launchAgentJobForProbe(t, job, materialized)
	runAgentJobProbe(t, got.Dir, got.Command)
	if marker := readAgentJobProbeMarker(t, materialized); marker != "legacy-materialization" {
		t.Fatalf("legacy execution came from %q", marker)
	}
	assertNoAgentJobProbeMarker(t, original)
}
