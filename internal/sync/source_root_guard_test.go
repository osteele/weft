package sync

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// Packaging a shared system root sweeps up other programs' files; tests whose
// jobs ran in "/tmp" left 17.6 GiB of temp-root tarballs on 2026-10-02.
func TestCreateSourceTarballRefusesSharedSystemRoots(t *testing.T) {
	home, _ := os.UserHomeDir()
	for _, dir := range []string{"/", "/tmp", "/private/tmp", os.TempDir(), home} {
		if dir == "" {
			continue
		}
		path, _, err := CreateSourceTarball(dir)
		if !errors.Is(err, ErrSourceRootTooBroad) {
			if path != "" {
				os.Remove(path)
			}
			t.Fatalf("CreateSourceTarball(%q) err = %v, want ErrSourceRootTooBroad", dir, err)
		}
	}
	project := t.TempDir()
	if err := os.WriteFile(filepath.Join(project, "main.py"), []byte("print(1)\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	path, _, err := CreateSourceTarball(project)
	if err != nil {
		t.Fatalf("project directory under the temp root refused: %v", err)
	}
	os.Remove(path)
}
