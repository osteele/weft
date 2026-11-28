package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/runner"
)

// With staged identities present, an output directory with nothing to upload
// is skipped, not reported as a failed upload.
func TestUploadOutputDirsSkipsEmptySelectionWithStagedIdentities(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(workDir, "output"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(workDir, "inputs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "inputs", "need.bin"), []byte("staged"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := runner.RecordStagedInputPaths(workDir, []string{"inputs/need.bin"}); err != nil {
		t.Fatal(err)
	}
	result := uploadOutputDirs(context.Background(), "bucket", 7358, 1, workDir, 0, 0, 0, []string{"output/"}, nil)
	for _, d := range result.Dirs {
		if d.Status == runner.UploadStatusFailed {
			t.Fatalf("empty output selection reported failed upload: %+v", d)
		}
	}
}

// A zero bound leaves that side of the upload window open, as the live
// uploader's unbounded end requires.
func TestOutputWindowFileListHonorsZeroBounds(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "result.json")
	if err := os.WriteFile(path, []byte("new"), 0o600); err != nil {
		t.Fatal(err)
	}
	list, count, size, err := outputWindowFileList(root, time.Now().Add(-time.Hour), time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 || size != 3 {
		t.Fatalf("unbounded-end selection = %d files, %d bytes; want 1 file, 3 bytes", count, size)
	}
	defer os.Remove(list)
	data, err := os.ReadFile(list)
	if err != nil || !bytes.Equal(data, []byte("result.json\x00")) {
		t.Fatalf("selection list = %q, %v", data, err)
	}
}
