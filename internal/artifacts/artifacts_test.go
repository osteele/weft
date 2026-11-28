package artifacts

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestParseManifest(t *testing.T) {
	content := `{"job_id":42,"artifacts":[{"name":"a","path":"out/a.txt"}]}`
	manifest, err := ParseManifest(content, 0)
	if err != nil {
		t.Fatalf("ParseManifest: %v", err)
	}
	if manifest.JobID != 42 {
		t.Fatalf("expected job id 42, got %d", manifest.JobID)
	}
	if len(manifest.Artifacts) != 1 || manifest.Artifacts[0].Path != "out/a.txt" {
		t.Fatalf("unexpected artifacts: %+v", manifest.Artifacts)
	}
}

func TestParseManifestFallbackJobID(t *testing.T) {
	content := `{"artifacts":[{"path":"out/a.txt"}]}`
	manifest, err := ParseManifest(content, 99)
	if err != nil {
		t.Fatalf("ParseManifest: %v", err)
	}
	if manifest.JobID != 99 {
		t.Fatalf("expected job id 99, got %d", manifest.JobID)
	}
}

func TestParseManifestPlainText(t *testing.T) {
	content := "data/exports/calibration_20260328.json\ndata/exports/summary.csv\n"
	manifest, err := ParseManifest(content, 42)
	if err != nil {
		t.Fatalf("ParseManifest plain text: %v", err)
	}
	if manifest.JobID != 42 {
		t.Fatalf("expected job id 42, got %d", manifest.JobID)
	}
	if len(manifest.Artifacts) != 2 {
		t.Fatalf("expected 2 artifacts, got %d: %+v", len(manifest.Artifacts), manifest.Artifacts)
	}
	if manifest.Artifacts[0].Path != "data/exports/calibration_20260328.json" {
		t.Fatalf("unexpected first artifact: %+v", manifest.Artifacts[0])
	}
	if manifest.Artifacts[1].Path != "data/exports/summary.csv" {
		t.Fatalf("unexpected second artifact: %+v", manifest.Artifacts[1])
	}
}

func TestParseManifestPlainTextBlankLines(t *testing.T) {
	content := "\n  output/results.json  \n\n"
	manifest, err := ParseManifest(content, 10)
	if err != nil {
		t.Fatalf("ParseManifest: %v", err)
	}
	if len(manifest.Artifacts) != 1 || manifest.Artifacts[0].Path != "output/results.json" {
		t.Fatalf("unexpected artifacts: %+v", manifest.Artifacts)
	}
}

func TestParseManifestRejectsMalformedJSONAndInlineSuffix(t *testing.T) {
	for name, content := range map[string]string{
		"unfinished object": `{"artifacts":[]` + "\nreported.txt\n",
		"inline suffix":     `{"artifacts":[]}reported.txt`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseManifest(content, 42); err == nil {
				t.Fatal("invalid JSON manifest accepted as script-reported paths")
			}
		})
	}
}

func TestFailedJSONProducerResolvesRelativeRootFromJobWorkingDir(t *testing.T) {
	for _, root := range []string{".", "captured"} {
		t.Run(root, func(t *testing.T) {
			workDir := t.TempDir()
			manifestPath := filepath.Join(t.TempDir(), "manifest.json")
			resultDir := filepath.Join(workDir, root, "reports")
			payload, err := json.Marshal(Manifest{
				JobID: 42, ArtifactRoot: root,
				Artifacts: []ArtifactSpec{{Name: "result", Path: "reports/result.txt"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "/bin/sh", "-c", `
				mkdir -p "$RESULT_DIR" &&
				printf '%s' 'completed before failure' > "$RESULT_DIR/result.txt" &&
				printf '%s' "$ARTIFACT_JSON" > "$WEFT_ARTIFACT_MANIFEST"
				exit 1
			`)
			cmd.Dir = workDir
			cmd.Env = []string{
				"PATH=/usr/bin:/bin", "RESULT_DIR=" + resultDir,
				"WEFT_ARTIFACT_MANIFEST=" + manifestPath,
				"ARTIFACT_JSON=" + string(payload),
			}
			var exit *exec.ExitError
			if err := cmd.Run(); !errors.As(err, &exit) || exit.ExitCode() != 1 {
				t.Fatalf("producer exit = %v; want exit 1", err)
			}
			manifest, err := ReadManifestFile(manifestPath, 42)
			if err != nil {
				t.Fatal(err)
			}
			spec := manifest.Artifacts[0]
			source := ResolveRemotePath(ResolveArtifactRoot(manifest, workDir), spec.Path)
			got, err := os.ReadFile(source)
			if err != nil {
				t.Fatalf("retrieve declared %q from %q after producer exit 1: %v", spec.Path, source, err)
			}
			if string(got) != "completed before failure" || spec.Path != "reports/result.txt" {
				t.Fatalf("unexpected payload %q or changed logical path %q", got, spec.Path)
			}
		})
	}
}

func TestLocalRelativePath(t *testing.T) {
	cases := map[string]string{
		"output/results.json":   "output/results.json",
		"./output/results.json": "output/results.json",
		"/tmp/results.json":     "results.json",
		"../results.json":       "results.json",
		"":                      "artifact",
	}
	for input, want := range cases {
		if got := LocalRelativePath(input); got != want {
			t.Fatalf("LocalRelativePath(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestMergeEnvVars(t *testing.T) {
	env := []string{"CUSTOM=1", "RJ_JOB_ID=5"}
	merged := MergeEnvVars(env, 12)
	found := false
	foundManifest := false
	foundNewJobID := false
	foundWeftJobID := false
	foundWeftManifest := false
	for _, ev := range merged {
		if ev == "RJ_JOB_ID=5" {
			found = true
		}
		if ev == "RJ_JOB_ID=12" {
			foundNewJobID = true
		}
		if ev == "RJ_ARTIFACT_MANIFEST=~/.cache/weft/artifacts/12.json" {
			foundManifest = true
		}
		if ev == "WEFT_JOB_ID=12" {
			foundWeftJobID = true
		}
		if ev == "WEFT_ARTIFACT_MANIFEST=~/.cache/weft/artifacts/12.json" {
			foundWeftManifest = true
		}
	}
	if !found {
		t.Fatalf("expected existing RJ_JOB_ID preserved")
	}
	if foundNewJobID {
		t.Fatalf("expected RJ_JOB_ID not to be overwritten")
	}
	if !foundManifest {
		t.Fatalf("expected RJ_ARTIFACT_MANIFEST to be added")
	}
	if !foundWeftJobID {
		t.Fatalf("expected WEFT_JOB_ID to be added")
	}
	if !foundWeftManifest {
		t.Fatalf("expected WEFT_ARTIFACT_MANIFEST to be added")
	}
}
