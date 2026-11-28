//go:build darwin

package cmd

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLocalAuthenticationCompileFailureIsUnavailable(t *testing.T) {
	tmpDir := t.TempDir()
	compiler := filepath.Join(tmpDir, "swiftc-fails")
	if err := os.WriteFile(compiler, []byte("#!/bin/sh\nprintf 'compiler failed' >&2\nexit 1\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	result, err := checkLocalAuthenticationWithCompiler(context.Background(), "delete test", compiler)
	if result != presenceUnavailable {
		t.Fatalf("presence result = %v, want unavailable", result)
	}
	if err == nil || !strings.Contains(err.Error(), "compiler failed") {
		t.Fatalf("compile error = %v, want compiler stderr", err)
	}
}
