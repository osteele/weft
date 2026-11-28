package runner

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestFilterStagedInputOutputs(t *testing.T) {
	work := t.TempDir()
	write := func(name, value string) {
		t.Helper()
		p := filepath.Join(work, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	unchanged := "output/input/file.bin"
	changed := "output/input/changed.bin"
	write(unchanged, "staged")
	write(changed, "rewritten")
	write("output/input/explicit.bin", "staged")
	files := []OutputFile{{RelPath: unchanged}, {RelPath: changed}, {RelPath: "output/input/explicit.bin"}, {RelPath: "output/input/unknown.bin"}}
	staged := map[string]string{
		unchanged:                   "" + sha256Hex("staged"),
		changed:                     sha256Hex("staged"),
		"output/input/explicit.bin": sha256Hex("staged"),
	}
	got := FilterStagedInputOutputs(work, files, staged, []string{"output/input/explicit.bin"})
	want := []string{changed, "output/input/explicit.bin", "output/input/unknown.bin"}
	if len(got) != len(want) {
		t.Fatalf("filtered outputs = %+v, want paths %v", got, want)
	}
	for i := range want {
		if got[i].RelPath != want[i] {
			t.Fatalf("filtered outputs = %+v, want paths %v", got, want)
		}
	}
}

func sha256Hex(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func TestDiscoverJobOutputsSinceExcludesUnchangedStagedInputs(t *testing.T) {
	work := t.TempDir()
	write := func(rel, value string) {
		t.Helper()
		p := filepath.Join(work, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("unchanged and modified", func(t *testing.T) {
		write("output/need.bin", "original")
		write("output/rewrite.bin", "original")
		if err := RecordStagedInputPaths(work, []string{"output/need.bin", "output/rewrite.bin"}); err != nil {
			t.Fatal(err)
		}
		write("output/rewrite.bin", "new output")
		files, err := DiscoverJobOutputsSince(work, []string{"output/"}, nil, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 1 || files[0].RelPath != "output/rewrite.bin" {
			t.Fatalf("discovered = %+v, want rewritten file only", files)
		}
	})
	t.Run("explicit declaration wins", func(t *testing.T) {
		work := t.TempDir()
		p := filepath.Join(work, "output", "declared.bin")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("same"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := RecordStagedInputPaths(work, []string{"output/declared.bin"}); err != nil {
			t.Fatal(err)
		}
		files, err := DiscoverJobOutputsSince(work, []string{"output/"}, []string{"output/declared.bin"}, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 1 || files[0].RelPath != "output/declared.bin" {
			t.Fatalf("discovered = %+v, want declared file", files)
		}
	})
	t.Run("directory members excluded", func(t *testing.T) {
		work := t.TempDir()
		for _, rel := range []string{"output/tree/a", "output/tree/sub/b"} {
			p := filepath.Join(work, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(rel), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := RecordStagedInputPaths(work, []string{"output/tree"}); err != nil {
			t.Fatal(err)
		}
		files, err := DiscoverJobOutputsSince(work, []string{"output/"}, nil, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 0 {
			t.Fatalf("discovered = %+v, want no unchanged directory members", files)
		}
	})
}

func TestResetStagedInputIdentitiesScopesAttempts(t *testing.T) {
	work := t.TempDir()
	path := filepath.Join(work, "output", "same.bin")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("identical bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RecordStagedInputPaths(work, []string{"output/same.bin"}); err != nil {
		t.Fatal(err)
	}
	if err := ResetStagedInputIdentities(work); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("identical bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	files, err := DiscoverJobOutputsSince(work, []string{"output/"}, nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].RelPath != "output/same.bin" {
		t.Fatalf("discovered = %+v, want job B's identical output retained", files)
	}
}

func TestDiscoverOutputs(t *testing.T) {
	t.Run("empty workdir", func(t *testing.T) {
		files, err := DiscoverOutputs("", []string{"output/"})
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 0 {
			t.Errorf("expected no files, got %d", len(files))
		}
	})

	t.Run("empty dirs", func(t *testing.T) {
		files, err := DiscoverOutputs("/tmp", nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 0 {
			t.Errorf("expected no files, got %d", len(files))
		}
	})

	t.Run("no output dir exists", func(t *testing.T) {
		tmpDir := t.TempDir()
		files, err := DiscoverOutputs(tmpDir, []string{"output/", "outputs/"})
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 0 {
			t.Errorf("expected no files, got %d", len(files))
		}
	})

	t.Run("discovers files in output dir", func(t *testing.T) {
		tmpDir := t.TempDir()
		outputDir := filepath.Join(tmpDir, "output")
		os.MkdirAll(outputDir, 0755)
		os.WriteFile(filepath.Join(outputDir, "results.json"), []byte(`{"accuracy": 0.95}`), 0644)
		os.WriteFile(filepath.Join(outputDir, "model.bin"), []byte("model data"), 0644)

		files, err := DiscoverOutputs(tmpDir, []string{"output/"})
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 2 {
			t.Fatalf("expected 2 files, got %d", len(files))
		}

		// Check that paths are relative to workDir
		paths := map[string]bool{}
		for _, f := range files {
			paths[f.RelPath] = true
			if f.SizeBytes <= 0 {
				t.Errorf("expected positive size for %s, got %d", f.RelPath, f.SizeBytes)
			}
		}
		if !paths["output/results.json"] {
			t.Error("expected output/results.json")
		}
		if !paths["output/model.bin"] {
			t.Error("expected output/model.bin")
		}
	})

	t.Run("discovers files in nested subdirs", func(t *testing.T) {
		tmpDir := t.TempDir()
		subDir := filepath.Join(tmpDir, "output", "checkpoints")
		os.MkdirAll(subDir, 0755)
		os.WriteFile(filepath.Join(subDir, "epoch1.pt"), []byte("checkpoint"), 0644)

		files, err := DiscoverOutputs(tmpDir, []string{"output/"})
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 1 {
			t.Fatalf("expected 1 file, got %d", len(files))
		}
		if files[0].RelPath != "output/checkpoints/epoch1.pt" {
			t.Errorf("unexpected path: %s", files[0].RelPath)
		}
	})

	t.Run("multiple output dirs", func(t *testing.T) {
		tmpDir := t.TempDir()
		os.MkdirAll(filepath.Join(tmpDir, "output"), 0755)
		os.MkdirAll(filepath.Join(tmpDir, "outputs"), 0755)
		os.WriteFile(filepath.Join(tmpDir, "output", "a.txt"), []byte("a"), 0644)
		os.WriteFile(filepath.Join(tmpDir, "outputs", "b.txt"), []byte("b"), 0644)

		files, err := DiscoverOutputs(tmpDir, []string{"output/", "outputs/"})
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 2 {
			t.Fatalf("expected 2 files, got %d", len(files))
		}
	})

	t.Run("expands bare tilde", func(t *testing.T) {
		homeDir := t.TempDir()
		t.Setenv("HOME", homeDir)
		outputDir := filepath.Join(homeDir, "output")
		if err := os.MkdirAll(outputDir, 0o755); err != nil {
			t.Fatalf("mkdir output: %v", err)
		}
		if err := os.WriteFile(filepath.Join(outputDir, "results.json"), []byte(`{}`), 0o644); err != nil {
			t.Fatalf("write results: %v", err)
		}

		files, err := DiscoverOutputs("~", []string{"output/"})
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 1 || files[0].RelPath != "output/results.json" {
			t.Fatalf("unexpected files: %+v", files)
		}
	})
}

func TestTotalSizeMB(t *testing.T) {
	files := []OutputFile{
		{RelPath: "a", SizeBytes: 1024 * 1024},      // 1 MB
		{RelPath: "b", SizeBytes: 50 * 1024 * 1024}, // 50 MB
	}
	if got := TotalSizeMB(files); got != 51 {
		t.Errorf("expected 51 MB, got %d", got)
	}

	if got := TotalSizeMB(nil); got != 0 {
		t.Errorf("expected 0, got %d", got)
	}
}

func TestDiscoverOutputRefs(t *testing.T) {
	tmpDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(tmpDir, "output", "bayes_course"), 0o755); err != nil {
		t.Fatalf("mkdir output dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "output", "bayes_course", "result.json"), []byte(`{}`), 0o644); err != nil {
		t.Fatalf("write result: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "metrics.json"), []byte(`{"loss": 1}`), 0o644); err != nil {
		t.Fatalf("write metrics: %v", err)
	}

	files, err := DiscoverOutputRefs(tmpDir, []string{
		"output/bayes_course/",
		"local:output/bayes_course/",
		"metrics.json",
		"hf:org/model",
		"missing/",
	})
	if err != nil {
		t.Fatal(err)
	}

	paths := map[string]bool{}
	for _, f := range files {
		paths[f.RelPath] = true
	}
	if !paths["output/bayes_course/result.json"] {
		t.Fatalf("expected declared output directory file, got %+v", files)
	}
	if !paths["metrics.json"] {
		t.Fatalf("expected declared output file, got %+v", files)
	}
	if paths["hf:org/model"] {
		t.Fatalf("data-location token was treated as a local file: %+v", files)
	}
}

func TestDiscoverOutputRefs_LocalOutputRef(t *testing.T) {
	tmpDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(tmpDir, "output", "exp-231"), 0o755); err != nil {
		t.Fatalf("mkdir output dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "output", "exp-231", "summary.json"), []byte(`{}`), 0o644); err != nil {
		t.Fatalf("write summary: %v", err)
	}

	files, err := DiscoverOutputRefs(tmpDir, []string{"local:output/exp-231/"})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := len(files), 1; got != want {
		t.Fatalf("file count = %d, want %d: %+v", got, want, files)
	}
	if files[0].RelPath != "output/exp-231/summary.json" {
		t.Fatalf("path = %q, want output/exp-231/summary.json", files[0].RelPath)
	}
}

func TestDiscoverJobOutputsSinceFiltersStaleSharedOutputFiles(t *testing.T) {
	tmpDir := t.TempDir()
	outputDir := filepath.Join(tmpDir, "output")
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		t.Fatalf("mkdir output: %v", err)
	}

	oldFile := filepath.Join(outputDir, "stale.csv")
	newFile := filepath.Join(outputDir, "fresh.csv")
	if err := os.WriteFile(oldFile, []byte("old"), 0o644); err != nil {
		t.Fatalf("write old: %v", err)
	}
	if err := os.WriteFile(newFile, []byte("new"), 0o644); err != nil {
		t.Fatalf("write new: %v", err)
	}

	threshold := time.Now().Add(-time.Minute)
	oldTime := threshold.Add(-time.Minute)
	newTime := threshold.Add(time.Minute)
	if err := os.Chtimes(oldFile, oldTime, oldTime); err != nil {
		t.Fatalf("chtimes old: %v", err)
	}
	if err := os.Chtimes(newFile, newTime, newTime); err != nil {
		t.Fatalf("chtimes new: %v", err)
	}

	files, err := DiscoverJobOutputsSince(tmpDir, []string{"output/"}, nil, threshold)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 {
		t.Fatalf("file count = %d, want 1: %+v", len(files), files)
	}
	if files[0].RelPath != "output/fresh.csv" {
		t.Fatalf("path = %q, want output/fresh.csv", files[0].RelPath)
	}
}

func TestFilterOutputFilesUntilDropsFilesNewerThanBound(t *testing.T) {
	tmpDir := t.TempDir()
	outDir := filepath.Join(tmpDir, "output")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatal(err)
	}
	early := filepath.Join(outDir, "early.csv")
	late := filepath.Join(outDir, "late.csv")
	for _, p := range []string{early, late} {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	bound := time.Now()
	if err := os.Chtimes(early, bound.Add(-time.Minute), bound.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(late, bound.Add(time.Minute), bound.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}

	files := []OutputFile{
		{RelPath: "output/early.csv", SizeBytes: 1},
		{RelPath: "output/late.csv", SizeBytes: 1},
	}
	filtered := FilterOutputFilesUntil(tmpDir, files, bound)
	if len(filtered) != 1 || filtered[0].RelPath != "output/early.csv" {
		t.Fatalf("filtered = %+v, want only output/early.csv", filtered)
	}

	// A zero bound leaves the list unchanged.
	if got := FilterOutputFilesUntil(tmpDir, files, time.Time{}); len(got) != 2 {
		t.Fatalf("zero bound filtered = %+v, want unchanged", got)
	}
}

func TestAttemptOutputThreshold(t *testing.T) {
	if got := AttemptOutputThreshold(0); !got.IsZero() {
		t.Errorf("AttemptOutputThreshold(0) = %v, want zero", got)
	}
	if got := AttemptOutputThreshold(-5); !got.IsZero() {
		t.Errorf("AttemptOutputThreshold(-5) = %v, want zero", got)
	}
	start := int64(1_700_000_000)
	want := time.Unix(start-1, 0)
	if got := AttemptOutputThreshold(start); !got.Equal(want) {
		t.Errorf("AttemptOutputThreshold(%d) = %v, want %v (start − 1s)", start, got, want)
	}
}

// A declared output of the workspace root keeps every discovered file,
// including unchanged staged inputs, in each spelling the CLI accepts.
func TestFilterStagedInputOutputsKeepsWorkspaceRootDeclaration(t *testing.T) {
	work := t.TempDir()
	rel := "output/need.bin"
	if err := os.MkdirAll(filepath.Join(work, "output"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, rel), []byte("staged"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RecordStagedInputPaths(work, []string{rel}); err != nil {
		t.Fatal(err)
	}
	staged, err := LoadStagedInputIdentities(work)
	if err != nil {
		t.Fatal(err)
	}
	files := []OutputFile{{RelPath: rel, SizeBytes: 6}}
	if got := FilterStagedInputOutputs(work, files, staged, nil); len(got) != 0 {
		t.Fatalf("undeclared unchanged staged input kept: %v", got)
	}
	for _, ref := range []string{".", "./", "local:."} {
		if got := FilterStagedInputOutputs(work, files, staged, []string{ref}); len(got) != 1 {
			t.Errorf("--output %q dropped unchanged staged input: %v", ref, got)
		}
	}
}
