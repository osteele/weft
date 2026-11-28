package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/runner"
)

// Publication accounting and custody must agree with the uploader: an
// unchanged staged input under output/ is neither counted nor uploaded from
// the custody mirror, while new outputs and declared outputs still are.
func TestStagedInputsExcludedFromPublicationEstimateAndCustody(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	write := func(rel, body string) {
		t.Helper()
		path := filepath.Join(workDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("output/need.bin", "staged input bytes")
	write("output/declared.bin", "declared staged")
	if err := runner.RecordStagedInputPaths(workDir, []string{"output/need.bin", "output/declared.bin"}); err != nil {
		t.Fatal(err)
	}
	write("output/result.json", "fresh")

	pw := postJobWork{
		jobID:              7356,
		workDir:            workDir,
		outputDirs:         []string{"output/"},
		declaredOutputRefs: []string{"output/declared.bin"},
		manifestPath:       filepath.Join(t.TempDir(), "absent-manifest.json"),
	}
	estimated, _, _, _ := estimatePostJobBytes(pw)
	if estimated == nil {
		t.Fatal("publication estimate unknown")
	}
	if want := int64(len("fresh") + len("declared staged")); *estimated != want {
		t.Fatalf("estimated bytes = %d, want %d (new output plus declared staged output only)", *estimated, want)
	}

	captures, err := publicationSourceCaptures(pw, artifacts.Manifest{}, workDir)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(captures, func(c custodyCapture) bool { return c.path == runner.StagedInputIdentitiesPath(workDir) }) {
		t.Fatalf("custody captures %+v omit the staged-input identity manifest", captures)
	}
	root := t.TempDir()
	if _, err := copyPublicationPayload(pw, artifacts.Manifest{}, workDir, root, ""); err != nil {
		t.Fatal(err)
	}
	mirror := custodyMirrorPath(root, workDir)
	staged, err := runner.LoadStagedInputIdentities(mirror)
	if err != nil || len(staged) == 0 {
		t.Fatalf("mirror identities = %v, %v; want the staged-input manifest", staged, err)
	}
	files := []runner.OutputFile{{RelPath: "output/need.bin"}, {RelPath: "output/declared.bin"}, {RelPath: "output/result.json"}}
	kept := runner.FilterStagedInputOutputs(mirror, files, staged, pw.declaredOutputRefs)
	var paths []string
	for _, f := range kept {
		paths = append(paths, f.RelPath)
	}
	if want := []string{"output/declared.bin", "output/result.json"}; !slices.Equal(paths, want) {
		t.Fatalf("mirror upload selection = %v, want %v", paths, want)
	}
}
