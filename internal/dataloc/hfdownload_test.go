package dataloc

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// runHFDownload runs hf_download with only the named stub tools on PATH and
// returns each stub's recorded argv, one line per argument.
func runHFDownload(t *testing.T, tools []string, repoType, repoID string) string {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	argv := filepath.Join(dir, "argv")
	for _, tool := range tools {
		stub := "#!/bin/sh\necho " + tool + " >> " + argv + "\nfor a in \"$@\"; do printf '%s\\n' \"$a\" >> " + argv + "; done\n"
		if err := os.WriteFile(filepath.Join(bin, tool), []byte(stub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// Files matching the exclude globs: an unquoted pattern would expand to
	// these names instead of reaching the CLI.
	work := filepath.Join(dir, "work")
	for _, f := range []string{"x.h5", "y.onnx", "z.ot"} {
		if err := os.MkdirAll(work, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(work, f), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("/bin/bash", "-c", HFDownloadShellFunc()+"hf_download \"$1\" \"$2\"\n", "bash", repoType, repoID)
	cmd.Dir = work
	cmd.Env = []string{"PATH=" + bin}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("hf_download: %v\n%s", err, out)
	}
	data, _ := os.ReadFile(argv)
	return string(data)
}

func TestHFDownloadShellFuncCurrentCLI(t *testing.T) {
	got := strings.Split(strings.TrimSpace(runHFDownload(t, []string{"hf"}, "model", "org/m")), "\n")
	if got[0] != "hf" || got[1] != "download" || got[2] != "org/m" {
		t.Fatalf("argv = %q, want hf download org/m ...", got)
	}
	for _, p := range HFModelDownloadExcludes {
		if !strings.Contains(strings.Join(got, "\n")+"\n", "--exclude\n"+p+"\n") {
			t.Fatalf("argv %q lacks --exclude %s", got, p)
		}
	}
}

// The legacy CLI's --exclude takes every following word, so the repo id must
// come before it; after it, the repo id would be read as a pattern.
func TestHFDownloadShellFuncLegacyCLIPutsRepoFirst(t *testing.T) {
	got := strings.Split(strings.TrimSpace(runHFDownload(t, []string{"huggingface-cli"}, "model", "org/m")), "\n")
	want := append([]string{"huggingface-cli", "download", "org/m", "--repo-type", "model", "--exclude"}, HFModelDownloadExcludes...)
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("argv = %q\nwant   %q", got, want)
	}
}

func TestHFDownloadShellFuncDatasetHasNoExcludes(t *testing.T) {
	got := runHFDownload(t, []string{"hf"}, "dataset", "org/d")
	if strings.Contains(got, "--exclude") {
		t.Fatalf("dataset download excluded files: %q", got)
	}
}

func TestHFDownloadShellFuncPythonFallback(t *testing.T) {
	got := runHFDownload(t, []string{"python3"}, "model", "org/m")
	for _, p := range HFModelDownloadExcludes {
		if !strings.Contains(got, `"`+p+`"`) {
			t.Fatalf("snapshot_download call lacks %q: %s", p, got)
		}
	}
}
