package runner

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestArtifactSatisfiedFile(t *testing.T) {
	tests := []struct {
		name     string
		logDir   string
		path     string
		version  int64
		expected string
	}{
		{"nested path", "/tmp/logs", "output/model.pt", 100, filepath.Join("/tmp/logs", "artifact-100-output%2Fmodel.pt.satisfied")},
		{"simple path", "/tmp/logs", "model.pt", 42, filepath.Join("/tmp/logs", "artifact-42-model.pt.satisfied")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ArtifactSatisfiedFile(tt.logDir, tt.path, tt.version)
			if got != tt.expected {
				t.Errorf("got %q, want %q", got, tt.expected)
			}
		})
	}
}

func TestRecordProducedArtifacts_WritesManifestEntries(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	jobID := int64(123)

	if err := RecordProducedArtifacts(jobID, []string{
		"cache/model.bin",
		"output/result.json:456",
	}); err != nil {
		t.Fatalf("RecordProducedArtifacts: %v", err)
	}

	manifestPath := filepath.Join(home, ".cache", "weft", "artifacts", "123.json")
	manifest, err := artifacts.ReadManifestFile(manifestPath, jobID)
	if err != nil {
		t.Fatalf("ReadManifestFile: %v", err)
	}
	if got, want := len(manifest.Artifacts), 2; got != want {
		t.Fatalf("artifact count = %d, want %d", got, want)
	}
	if manifest.Artifacts[0].Path != "cache/model.bin" {
		t.Fatalf("first artifact path = %q, want %q", manifest.Artifacts[0].Path, "cache/model.bin")
	}
	if manifest.Artifacts[1].Path != "output/result.json" {
		t.Fatalf("second artifact path = %q, want %q", manifest.Artifacts[1].Path, "output/result.json")
	}
}

// Regression: --produces declarations must be visible in the manifest BEFORE
// the script runs (so the periodic 60s output uploader can pick up large
// in-progress files like checkpoints), not only after exit. We exercise the
// full RunSingleJob path with a script that sleeps long enough that the
// manifest must be present before the script writes its files.
func TestRunSingleJob_PreRegistersProducesBeforeRun(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	logDir := t.TempDir()
	workDir := t.TempDir()
	jobID := int64(7777)

	manifestPath := filepath.Join(home, ".cache", "weft", "artifacts", "7777.json")

	// Script: assert the manifest already contains both --produces entries
	// before doing any work. If pre-registration regresses, the script will
	// fail and the test will catch it.
	cmd := `python3 -c '
import json, os, sys
m = json.load(open(os.environ["WEFT_ARTIFACT_MANIFEST"]))
paths = sorted(a["path"] for a in m["artifacts"])
expected = ["output/ckpt.pt", "output/results.json"]
assert paths == expected, f"manifest paths = {paths!r}, want {expected!r}"
'`

	cfg := SingleJobConfig{
		JobID: jobID,
		Job: opsqueue.CommandJob{
			Cmd:      cmd,
			Produces: []string{"output/ckpt.pt", "output/results.json"},
		},
		LogDir:         logDir,
		WorkingDir:     workDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		// Surface log to help debugging if the assertion failed.
		paths := NewJobPaths(logDir, jobID)
		logData, _ := os.ReadFile(paths.Log)
		t.Fatalf("script exit %d (manifest pre-registration regression?). log:\n%s", ei.ExitCode, logData)
	}

	manifest, err := artifacts.ReadManifestFile(manifestPath, jobID)
	if err != nil {
		t.Fatalf("ReadManifestFile: %v", err)
	}
	if got, want := len(manifest.Artifacts), 2; got != want {
		t.Fatalf("artifact count = %d, want %d (manifest=%+v)", got, want, manifest.Artifacts)
	}
}

func TestRunSingleJob_AppendedArtifactsSurviveDeclaredManifest(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	const jobID int64 = 7778
	cfg := SingleJobConfig{
		JobID: jobID,
		Job: opsqueue.CommandJob{
			Cmd: `printf declared > declared.txt
printf dynamic > reported.txt
printf '%s\n' reported.txt >> "$WEFT_ARTIFACT_MANIFEST"`,
			Produces: []string{"declared.txt"},
		},
		LogDir:         t.TempDir(),
		WorkingDir:     t.TempDir(),
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}
	exit, err := RunSingleJob(context.Background(), cfg)
	if err != nil || exit.ExitCode != 0 {
		t.Fatalf("RunSingleJob: exit=%+v, error=%v", exit, err)
	}
	manifestPath := filepath.Join(home, ".cache", "weft", "artifacts", "7778.json")
	manifest, err := artifacts.ReadManifestFile(manifestPath, jobID)
	if err != nil {
		t.Fatal(err)
	}
	paths := make(map[string]bool, len(manifest.Artifacts))
	for _, artifact := range manifest.Artifacts {
		paths[artifact.Path] = true
	}
	if !paths["declared.txt"] || !paths["reported.txt"] {
		t.Fatalf("declared or script-reported artifact lost: %+v", manifest.Artifacts)
	}
}

func TestRecordProducedArtifacts_MergesExistingManifest(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	jobID := int64(124)
	manifestPath := filepath.Join(home, ".cache", "weft", "artifacts", "124.json")
	if err := os.MkdirAll(filepath.Dir(manifestPath), 0o755); err != nil {
		t.Fatalf("mkdir manifest dir: %v", err)
	}
	seed := artifacts.Manifest{
		JobID:     jobID,
		Artifacts: []artifacts.ArtifactSpec{{Path: "output/already.json"}},
	}
	if err := artifacts.WriteManifestFile(manifestPath, seed); err != nil {
		t.Fatalf("WriteManifestFile: %v", err)
	}

	if err := RecordProducedArtifacts(jobID, []string{
		"output/already.json",
		"output/new.json",
	}); err != nil {
		t.Fatalf("RecordProducedArtifacts: %v", err)
	}

	manifest, err := artifacts.ReadManifestFile(manifestPath, jobID)
	if err != nil {
		t.Fatalf("ReadManifestFile: %v", err)
	}
	if got, want := len(manifest.Artifacts), 2; got != want {
		t.Fatalf("artifact count = %d, want %d", got, want)
	}
	if manifest.Artifacts[0].Path != "output/already.json" || manifest.Artifacts[1].Path != "output/new.json" {
		t.Fatalf("artifact paths = %+v", manifest.Artifacts)
	}
}

func TestRecordDeclaredArtifacts_IncludesLocalOutputs(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	jobID := int64(125)

	if err := RecordDeclaredArtifacts(jobID, []string{"output/model.pt:456"}, []string{
		"local:output/exp-231/",
		"checkpoint:phase-residual",
	}); err != nil {
		t.Fatalf("RecordDeclaredArtifacts: %v", err)
	}

	manifestPath := filepath.Join(home, ".cache", "weft", "artifacts", "125.json")
	manifest, err := artifacts.ReadManifestFile(manifestPath, jobID)
	if err != nil {
		t.Fatalf("ReadManifestFile: %v", err)
	}
	paths := make(map[string]bool, len(manifest.Artifacts))
	for _, artifact := range manifest.Artifacts {
		paths[artifact.Path] = true
	}
	if !paths["output/model.pt"] {
		t.Fatalf("produces path missing from manifest: %+v", manifest.Artifacts)
	}
	if !paths["output/exp-231/"] {
		t.Fatalf("local output path missing from manifest: %+v", manifest.Artifacts)
	}
	if paths["checkpoint:phase-residual"] {
		t.Fatalf("non-filesystem data output was added to manifest: %+v", manifest.Artifacts)
	}
}
