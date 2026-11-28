package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/cloud"
)

type nativeHFTransferFixture struct {
	job                        cloud.AgentJob
	ready, stopped, wallPassed string
}

func makeNativeHFTransferFixture(t *testing.T, jobID, runID int64) nativeHFTransferFixture {
	t.Helper()
	home := t.TempDir()
	work := filepath.Join(t.TempDir(), cloud.AttemptDirName(jobID, runID), "project")
	bin := filepath.Join(home, ".local", "bin")
	for _, dir := range []string{work, bin} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	fixture := nativeHFTransferFixture{
		job:   cloud.AgentJob{ID: jobID, RunID: runID, Dir: work, Command: "true", Inputs: []string{"hf:fixture/owned-transfer"}},
		ready: filepath.Join(work, "hf-ready"), stopped: filepath.Join(work, "hf-stopped"), wallPassed: filepath.Join(work, "hf-wall-excluded"),
	}
	script := `#!/bin/sh
if [ "$1" != download ]; then exit 0; fi
trap 'printf stopped > "$HF_FIXTURE_STOPPED"; exit 143' TERM
printf ready > "$HF_FIXTURE_READY"
sleep 1.2
printf staged > "$HF_FIXTURE_WALL"
while :; do sleep 0.05; done
`
	if err := os.WriteFile(filepath.Join(bin, "hf"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{
		"HOME": home, "PATH": bin + ":/usr/bin:/bin", "HF_HOME": filepath.Join(home, "hf-cache"), "HF_TOKEN": "", "TMPDIR": t.TempDir(),
		"HF_FIXTURE_READY": fixture.ready, "HF_FIXTURE_STOPPED": fixture.stopped, "HF_FIXTURE_WALL": fixture.wallPassed,
		"SSH_CLIENT": "", "SSH_CONNECTION": "",
	} {
		t.Setenv(key, value)
	}
	return fixture
}
