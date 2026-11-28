package util

import (
	"os"
	"path/filepath"
	"testing"
)

// The runner's pid-reuse check compares base names, so the path must be the
// full one even for a name longer than Linux's 15-character comm limit.
func TestProcessExecutableReportsOwnProgram(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	exe, ok := ProcessExecutable(os.Getpid())
	if !ok {
		t.Fatal("could not read this process's executable")
	}
	if filepath.Base(exe) != filepath.Base(self) {
		t.Fatalf("executable = %q, want base %q", exe, filepath.Base(self))
	}
}

// A pid that does not exist yields no answer rather than an empty path.
func TestProcessExecutableUnknownPid(t *testing.T) {
	if exe, ok := ProcessExecutable(1<<30 - 7); ok {
		t.Fatalf("executable = %q for a nonexistent pid, want ok=false", exe)
	}
}
