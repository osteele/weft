package main

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/runner"
)

// Real-runtime regression for the attempt environment guard (wb281): uv
// reached through a shell wrapper whose text names no uv must still build
// its ephemeral environment inside the exact attempt's own tree, and two
// equal-source attempts must not share that environment. The wrapper is run
// through the agent's own job environment (singleJobConfigForAgentJob) and
// the real runner, offline, against a tiny local wheel. Skipped only where
// uv or a local Python interpreter is genuinely unavailable.

const uvProbeChildTimeout = 2 * time.Minute

// probeWheelName and probeWheelVersion name the tiny local wheel fixture.
const (
	probeWheelName    = "weftprobe"
	probeWheelVersion = "0.1.0"
)

// writeProbeWheel writes a pure-Python wheel with a complete RECORD, so uv
// installs it offline without any index.
func writeProbeWheel(t *testing.T, dir string) string {
	t.Helper()
	distInfo := probeWheelName + "-" + probeWheelVersion + ".dist-info"
	files := []struct{ name, body string }{
		{probeWheelName + "/__init__.py", "VALUE = \"pristine\"\n"},
		{distInfo + "/METADATA", "Metadata-Version: 2.1\nName: " + probeWheelName + "\nVersion: " + probeWheelVersion + "\n"},
		{distInfo + "/WHEEL", "Wheel-Version: 1.0\nGenerator: weft-test\nRoot-Is-Purelib: true\nTag: py3-none-any\n"},
	}
	path := filepath.Join(dir, probeWheelName+"-"+probeWheelVersion+"-py3-none-any.whl")
	out, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(out)
	var record strings.Builder
	for _, file := range files {
		w, err := zw.Create(file.name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(file.body)); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256([]byte(file.body))
		fmt.Fprintf(&record, "%s,sha256=%s,%d\n", file.name, base64.RawURLEncoding.EncodeToString(sum[:]), len(file.body))
	}
	fmt.Fprintf(&record, "%s/RECORD,,\n", distInfo)
	w, err := zw.Create(distInfo + "/RECORD")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte(record.String())); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// probeScript reports the interpreter's environment and whether an earlier
// attempt's mutation is visible, then (in mutate mode) edits its installed
// package file and drops a marker in its environment.
const probeScript = `import json, os, sys
import weftprobe
marker = os.path.join(sys.prefix, "weft-attempt-marker")
report = {
    "prefix": os.path.realpath(sys.prefix),
    "module": os.path.realpath(weftprobe.__file__),
    "mutated_before": hasattr(weftprobe, "MUTATED"),
    "marker_before": os.path.exists(marker),
}
if os.environ["PROBE_MODE"] == "mutate":
    with open(weftprobe.__file__, "a") as fh:
        fh.write("MUTATED = True\n")
    with open(marker, "w") as fh:
        fh.write("written by the first attempt\n")
with open(os.environ["PROBE_RESULT"], "w") as fh:
    json.dump(report, fh)
`

// launchScript reaches uv only through $PROBE_TOOL: neither it nor the job
// command names uv.
const launchScript = `#!/bin/sh
set -eu
"$PROBE_TOOL" run --offline --no-project --with "$PROBE_WHEEL" python probe.py
`

type uvProbeReport struct {
	Prefix        string `json:"prefix"`
	Module        string `json:"module"`
	MutatedBefore bool   `json:"mutated_before"`
	MarkerBefore  bool   `json:"marker_before"`
}

// findProbePython returns an interpreter uv can use offline, or skips.
func findProbePython(t *testing.T, uvPath string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, uvPath, "python", "find")
	cmd.Dir = t.TempDir()
	cmd.Env = append(os.Environ(), "UV_PYTHON_DOWNLOADS=never", "UV_NO_CONFIG=1", "UV_OFFLINE=1")
	out, err := cmd.Output()
	python := strings.TrimSpace(string(out))
	if err != nil || python == "" {
		t.Skipf("uv cannot find a local Python interpreter offline: %v", err)
	}
	return python
}

// makeTreeWritable lets the test's temporary-directory cleanup remove any
// read-only entries uv may leave in a cache.
func makeTreeWritable(root string) {
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			_ = os.Chmod(path, 0o755)
		}
		return nil
	})
}

func TestShellWrappedUVEphemeralEnvironmentIsAttemptPrivate(t *testing.T) {
	uvPath, err := exec.LookPath("uv")
	if err != nil {
		t.Skip("uv is not installed")
	}
	python := findProbePython(t, uvPath)

	base := t.TempDir()
	t.Cleanup(func() { makeTreeWritable(base) })
	wheel := writeProbeWheel(t, t.TempDir())
	// What the rental bootstrap and image hand every process: a shared uv
	// cache and a hardlink install mode. Neither may reach an attempt.
	sharedCache := filepath.Join(base, "shared-uv-cache")
	if err := os.MkdirAll(sharedCache, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("UV_CACHE_DIR", sharedCache)
	t.Setenv("UV_LINK_MODE", "hardlink")
	for _, key := range []string{"VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT", "CONDA_PREFIX"} {
		t.Setenv(key, "")
		os.Unsetenv(key)
	}

	run := func(jobID, runID int64, mode string) uvProbeReport {
		t.Helper()
		job := cloud.AgentJob{
			ID: jobID, RunID: runID, Command: "sh launch.sh", SetupPolicy: "none",
			Dir: filepath.Join(base, "attempts", cloud.AttemptDirName(jobID, runID), "project"),
		}
		result := filepath.Join(job.Dir, "probe-result.json")
		// Equal source in both attempts, including a project .env that also
		// aims uv at the shared cache.
		for name, body := range map[string]string{
			"launch.sh": launchScript,
			"probe.py":  probeScript,
			".env":      "UV_CACHE_DIR=" + sharedCache + "\n",
		} {
			path := filepath.Join(job.Dir, name)
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		job.Env = []string{
			"PROBE_TOOL=" + uvPath,
			"PROBE_WHEEL=" + wheel,
			"PROBE_MODE=" + mode,
			"PROBE_RESULT=" + result,
			"UV_PYTHON=" + python,
			"UV_PYTHON_DOWNLOADS=never",
			"UV_NO_CONFIG=1",
			"UV_OFFLINE=1",
		}
		logDir := t.TempDir()
		cfg := singleJobConfigForAgentJob(job, jobSequenceConfig{InstanceID: 1, LogDir: logDir, StartTime: time.Now()}, job.Dir, uvProbeChildTimeout)
		// This offline environment fixture has no instance phase publisher.
		cfg.OnPhase = nil
		cfg.SkipProbes = true
		cfg.SampleInterval = 200 * time.Millisecond
		ei, err := runner.RunSingleJob(context.Background(), cfg)
		if err != nil || ei.ExitCode != 0 {
			logData, _ := os.ReadFile(runner.NewJobPaths(logDir, job.ID).Log)
			t.Fatalf("attempt job %d run %d exit=%d err=%v\n%s", jobID, runID, ei.ExitCode, err, logData)
		}
		data, err := os.ReadFile(result)
		if err != nil {
			t.Fatalf("attempt job %d run %d wrote no probe result: %v", jobID, runID, err)
		}
		var report uvProbeReport
		if err := json.Unmarshal(data, &report); err != nil {
			t.Fatalf("decode probe result %s: %v", data, err)
		}
		root, err := filepath.EvalSymlinks(attemptTreeRoot(job))
		if err != nil {
			t.Fatal(err)
		}
		for what, path := range map[string]string{"sys.prefix": report.Prefix, "installed module": report.Module} {
			if !pathWithin(root, filepath.Clean(path)) {
				t.Fatalf("attempt job %d run %d %s %s is outside its exact-attempt tree %s", jobID, runID, what, path, root)
			}
		}
		return report
	}

	// Same logical job, two physical attempts with equal source: the first
	// mutates its environment, the second must not observe it.
	first := run(9811, 98110, "mutate")
	second := run(9811, 98111, "check")
	if first.Prefix == second.Prefix {
		t.Fatalf("both attempts ran in one environment %s", first.Prefix)
	}
	if second.MutatedBefore || second.MarkerBefore {
		t.Fatalf("second attempt observed the first attempt's environment mutation: %+v", second)
	}
	if a, errA := os.Stat(first.Module); errA == nil {
		if b, errB := os.Stat(second.Module); errB == nil && os.SameFile(a, b) {
			t.Fatalf("attempts share installed file %s / %s", first.Module, second.Module)
		}
	}
	entries, err := os.ReadDir(sharedCache)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("workload wrote the shared uv cache: %v", entries)
	}
}
