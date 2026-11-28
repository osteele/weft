package cmd

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLocalAuthenticationCommandEnvironmentAndArgv(t *testing.T) {
	tmpDir := t.TempDir()
	if err := os.Chmod(tmpDir, 0o700); err != nil {
		t.Fatal(err)
	}
	const reason = `delete a"b\nobjects`
	const nonce = "expected-approval-token"
	sourcePath := filepath.Join(tmpDir, "presence.swift")
	executablePath := filepath.Join(tmpDir, "weft")

	compile := newLocalAuthenticationCompileCommand(context.Background(), "/usr/bin/swiftc", sourcePath, executablePath, tmpDir)
	wantCompileArgs := []string{"/usr/bin/swiftc", "-o", executablePath, sourcePath}
	assertLocalAuthenticationArgs(t, compile.Args, wantCompileArgs)
	assertLocalAuthenticationEnvironment(t, compile.Env, tmpDir)
	if filepath.Base(compile.Args[2]) != "weft" || filepath.Dir(compile.Args[2]) != tmpDir {
		t.Fatalf("compile output = %q, want weft inside private dir %q", compile.Args[2], tmpDir)
	}

	command := newLocalAuthenticationCommand(context.Background(), executablePath, reason, nonce, tmpDir)
	assertLocalAuthenticationArgs(t, command.Args, []string{executablePath, reason, nonce})
	assertLocalAuthenticationEnvironment(t, command.Env, tmpDir)
	info, err := os.Stat(filepath.Clean(tmpDir))
	if err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("TMPDIR mode = %v, err = %v; want 0700", info, err)
	}
}

func assertLocalAuthenticationEnvironment(t *testing.T, env []string, tmpDir string) {
	t.Helper()
	if len(env) != 3 {
		t.Fatalf("command Env = %v, want only PATH, HOME, TMPDIR", env)
	}
	wantEnv := map[string]string{"PATH": "/usr/bin:/bin", "HOME": tmpDir, "TMPDIR": tmpDir}
	for _, entry := range env {
		key, value, ok := strings.Cut(entry, "=")
		if !ok {
			t.Fatalf("malformed Env entry %q", entry)
		}
		if _, ok := wantEnv[key]; !ok {
			t.Errorf("unexpected environment variable %q", key)
		}
		if value != wantEnv[key] {
			t.Errorf("%s = %q, want %q", key, value, wantEnv[key])
		}
		delete(wantEnv, key)
	}
	if len(wantEnv) != 0 {
		t.Errorf("missing environment keys: %v", wantEnv)
	}
}

func assertLocalAuthenticationArgs(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("command Args = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("command Args[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestLocalAuthenticationApprovalRequiresExactNonce(t *testing.T) {
	const nonce = "approval-token"
	for _, tc := range []struct {
		output string
		want   bool
	}{
		{output: nonce + "\n", want: true},
		{output: "", want: false},
		{output: "wrong-token\n", want: false},
		{output: nonce + "\nextra", want: false},
	} {
		if got := localAuthenticationApprovalMatches(tc.output, nonce); got != tc.want {
			t.Errorf("localAuthenticationApprovalMatches(%q) = %t, want %t", tc.output, got, tc.want)
		}
	}
	if localAuthenticationApprovalMatches(nonce+"\n", "") {
		t.Error("empty nonce approved")
	}
}
