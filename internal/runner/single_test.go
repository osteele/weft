package runner

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestRunSingleJob_EchoHello(t *testing.T) {
	logDir := t.TempDir()

	cfg := SingleJobConfig{
		JobID:          42,
		Job:            opsqueue.CommandJob{Cmd: "echo hello"},
		LogDir:         logDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		logData, _ := os.ReadFile(NewJobPaths(logDir, 51).Log)
		t.Fatalf("RunSingleJob: %v\nlog:\n%s", err, logData)
	}
	if ei.ExitCode != 0 {
		t.Errorf("exit code = %d, want 0", ei.ExitCode)
	}

	// Check that key files were written
	paths := NewJobPaths(logDir, 42)

	for _, check := range []struct {
		name string
		path string
	}{
		{"log", paths.Log},
		{"status", paths.Status},
		{"meta", paths.Meta},
		{"completion", paths.Completion},
		{"phases", paths.Phases},
	} {
		if _, err := os.Stat(check.path); err != nil {
			t.Errorf("%s file not found: %s", check.name, check.path)
		}
	}

	// Verify status file contains exit code 0
	code, ok := ReadStatusFile(paths.Status)
	if !ok {
		t.Fatal("could not read status file")
	}
	if code != 0 {
		t.Errorf("status file exit code = %d, want 0", code)
	}

	// Verify log contains "hello"
	logData, err := os.ReadFile(paths.Log)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	if got := string(logData); !strings.Contains(got, "hello") {
		t.Errorf("log does not contain 'hello': %s", got)
	}
}

func TestRunSingleJob_ExplicitCPUVisibility(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  []string
		gpu  string
		cpu  bool
	}{
		{name: "empty hides automatic GPU", env: []string{"CUDA_VISIBLE_DEVICES="}, cpu: true},
		{name: "empty hides constrained GPU", env: []string{"CUDA_VISIBLE_DEVICES="}, gpu: "0", cpu: true},
		{name: "last empty wins", env: []string{"CUDA_VISIBLE_DEVICES=0", "CUDA_VISIBLE_DEVICES="}, cpu: true},
		{name: "last nonempty keeps CUDA gate", env: []string{"CUDA_VISIBLE_DEVICES=", "CUDA_VISIBLE_DEVICES=0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installBenchmarkGPUFixture(t, "idle")
			workDir, logDir, bin := t.TempDir(), t.TempDir(), t.TempDir()
			writeFile(t, filepath.Join(workDir, "pyproject.toml"), "[project]\nname = \"cpu-visibility\"\nversion = \"0.1.0\"\ndependencies = [\"torch\"]\n")
			// The external interpreter models a host on which CUDA cannot
			// initialize. GPU jobs must fail before their command starts.
			probe := "#!/bin/sh\nprintf '%s\\n' '" + torchPreflightPythonStartedMarker + "' '" + torchPreflightTorchImportedMarker + "'\nexit 1\n"
			if err := os.WriteFile(filepath.Join(bin, "python"), []byte(probe), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			ei, err := RunSingleJob(context.Background(), SingleJobConfig{
				JobID: 421,
				Job: opsqueue.CommandJob{
					Cmd: `printf 'visibility=<%s>\n' "${CUDA_VISIBLE_DEVICES-unset}" > result`,
					Env: tc.env,
					GPU: tc.gpu,
				},
				WorkingDir: workDir, LogDir: logDir,
				SetupPrewarmed: true, SkipProbes: true,
			})
			result, readErr := os.ReadFile(filepath.Join(workDir, "result"))
			if tc.cpu {
				if err != nil || ei.ExitCode != 0 || readErr != nil || string(result) != "visibility=<>\n" {
					t.Fatalf("CPU command: exit=%+v err=%v result=%q read=%v", ei, err, result, readErr)
				}
				return
			}
			if err == nil || ei.ExitCode == 0 || !os.IsNotExist(readErr) {
				t.Fatalf("CUDA gate: exit=%+v err=%v result=%q read=%v", ei, err, result, readErr)
			}
			if reason := ReadFailureReasonFile(NewJobPaths(logDir, 421).FailureReason); reason != "infra_torch_preflight_failed" {
				t.Fatalf("failure reason = %q, want infrastructure CUDA failure; exit=%+v err=%v", reason, ei, err)
			}
		})
	}
}
func TestRunSingleJobCUDARequiresJobIntent(t *testing.T) {
	for _, tc := range []struct {
		name string
		gpu  string
	}{
		{name: "CPU job on GPU rental"},
		{name: "declared GPU job", gpu: "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installBenchmarkGPUFixture(t, "idle")
			workDir, logDir, bin := t.TempDir(), t.TempDir(), t.TempDir()
			writeFile(t, filepath.Join(workDir, "pyproject.toml"), "[project]\nname = \"cpu-intent\"\nversion = \"0.1.0\"\ndependencies = [\"torch\"]\n")
			probe := "#!/bin/sh\nprintf '%s\\n' '" + torchPreflightPythonStartedMarker + "' '" + torchPreflightTorchImportedMarker + "'\nexit 1\n"
			if err := os.WriteFile(filepath.Join(bin, "python"), []byte(probe), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			ei, runErr := RunSingleJob(context.Background(), SingleJobConfig{
				JobID: 422,
				Job: opsqueue.CommandJob{
					Cmd: `printf 'CPU work completed\n' > result`,
					GPU: tc.gpu,
				},
				WorkingDir: workDir, LogDir: logDir,
				SetupPrewarmed: true, SkipProbes: true,
			})
			result, readErr := os.ReadFile(filepath.Join(workDir, "result"))
			if tc.gpu == "" {
				if runErr != nil || ei.ExitCode != 0 || readErr != nil || string(result) != "CPU work completed\n" {
					t.Fatalf("CPU work blocked by unrelated CUDA: exit=%+v err=%v result=%q read=%v", ei, runErr, result, readErr)
				}
				return
			}
			if runErr == nil || ei.ExitCode == 0 || !os.IsNotExist(readErr) {
				t.Fatalf("GPU command bypassed CUDA preflight: exit=%+v err=%v result=%q read=%v", ei, runErr, result, readErr)
			}
			if got := ReadFailureReasonFile(NewJobPaths(logDir, 422).FailureReason); got != "infra_torch_preflight_failed" {
				t.Fatalf("GPU failure attribution = %q, want infrastructure CUDA failure; exit=%+v err=%v", got, ei, runErr)
			}
		})
	}
}

// wj16121: the offer promised an RTX 8000; the bootstrap probe found an
// uncatalogued "Quadro RTX 8000". The runner's GPU admission gate must
// recognize positive NVIDIA branding the same way placement does, so the
// broad class admits the device and the submitted command runs.
func TestRunSingleJobGPUAdmissionRecognizesUncataloguedNVIDIABranding(t *testing.T) {
	installBenchmarkGPUFixture(t, "idle")
	t.Setenv("WEFT_TEST_GPU_NAME", "Quadro RTX 8000")
	workDir, logDir := t.TempDir(), t.TempDir()
	marker := filepath.Join(workDir, "ran")
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID:      16121,
		Job:        opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPUClass: "nvidia"},
		WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
	})
	if err != nil || ei.ExitCode != 0 {
		t.Fatalf("broad nvidia admission rejected an uncatalogued Quadro: exit=%+v err=%v", ei, err)
	}
	if _, statErr := os.Stat(marker); statErr != nil {
		t.Fatalf("command never ran after admission: %v", statErr)
	}
}

// Branding carries no architecture facts and no vendor evidence admits
// nothing: a generation request on the same uncatalogued device, and a broad
// nvidia request against an unbranded device, are rejected inside weft's own
// GPU admission gate before the user command exists. The rejection keeps its
// typed admission provenance through the failure_reason file and the
// completion record instead of decaying into the generic command-failure
// reason the controller would read as a job fault.
func TestRunSingleJobGPUAdmissionRejectionKeepsTypedProvenance(t *testing.T) {
	for _, tc := range []struct {
		name     string
		device   string
		gpuClass string
	}{
		{name: "generation stays fail-closed on uncatalogued branding", device: "Quadro RTX 8000", gpuClass: "turing+"},
		{name: "unknown vendor never satisfies broad nvidia", device: "Future Accelerator Z9", gpuClass: "nvidia"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installBenchmarkGPUFixture(t, "idle")
			t.Setenv("WEFT_TEST_GPU_NAME", tc.device)
			workDir, logDir := t.TempDir(), t.TempDir()
			marker := filepath.Join(workDir, "ran")
			ei, err := RunSingleJob(context.Background(), SingleJobConfig{
				JobID:      16122,
				Job:        opsqueue.CommandJob{Cmd: fmt.Sprintf("touch %q", marker), GPUClass: tc.gpuClass},
				WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
			})
			paths := NewJobPaths(logDir, 16122)
			if err == nil || ei.ExitCode == 0 {
				t.Fatalf("GPU admission gate did not reject %q vs %q: exit=%+v err=%v", tc.device, tc.gpuClass, ei, err)
			}
			if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
				t.Fatalf("user command started despite admission rejection: %v", statErr)
			}
			reason := ReadFailureReasonFile(paths.FailureReason)
			if reason != db.FailureReasonGPUPreflightFailed {
				t.Fatalf("failure_reason = %q, want non-count GPU admission reason %q", reason, db.FailureReasonGPUPreflightFailed)
			}
			if db.IsInfraFailureReason(reason) {
				t.Fatalf("unknown-device rejection reason %q must not classify as infrastructure", reason)
			}
			completion, readErr := ReadCompletionRecord(paths)
			if readErr != nil {
				t.Fatalf("read completion record: %v", readErr)
			}
			if completion.FailureReason != db.FailureReasonGPUPreflightFailed {
				t.Fatalf("completion failure reason = %q, want non-count GPU admission reason %q", completion.FailureReason, db.FailureReasonGPUPreflightFailed)
			}
		})
	}
}

// A genuine scientific-command failure after successful admission remains a
// command failure: the completion record carries the command's own dynamic
// exit reason, never the admission reason.
func TestRunSingleJobGPUCommandFailureKeepsCommandAttribution(t *testing.T) {
	installBenchmarkGPUFixture(t, "idle")
	t.Setenv("WEFT_TEST_GPU_NAME", "Quadro RTX 8000")
	workDir, logDir := t.TempDir(), t.TempDir()
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID:      16123,
		Job:        opsqueue.CommandJob{Cmd: "exit 3", GPUClass: "nvidia"},
		WorkingDir: workDir, LogDir: logDir, SkipProbes: true,
	})
	if err != nil || ei.ExitCode != 3 {
		t.Fatalf("admitted command did not run to its own exit: exit=%+v err=%v", ei, err)
	}
	completion, readErr := ReadCompletionRecord(NewJobPaths(logDir, 16123))
	if readErr != nil {
		t.Fatalf("read completion record: %v", readErr)
	}
	if completion.FailureReason != "exit_3" {
		t.Fatalf("completion failure reason = %q, want the command's exit_3", completion.FailureReason)
	}
}

func TestRunSingleJob_TorchPreflightTimeoutWritesTerminalStatus(t *testing.T) {
	installBenchmarkGPUFixture(t, "idle")
	logDir := t.TempDir()
	workingDir := t.TempDir()
	if err := os.WriteFile(
		filepath.Join(workingDir, "pyproject.toml"),
		[]byte("[project]\nname = \"preflight-timeout\"\nversion = \"0.1.0\"\ndependencies = [\"torch\"]\n"),
		0o644,
	); err != nil {
		t.Fatal(err)
	}

	fakeBin := t.TempDir()
	fakeBash := filepath.Join(fakeBin, "bash")
	script := "#!/bin/sh\nprintf '%s\\n' '" + torchPreflightPythonStartedMarker + "' '" + torchPreflightTorchImportedMarker + "'\nexec sleep 10\n"
	if err := os.WriteFile(fakeBash, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeBin+string(os.PathListSeparator)+os.Getenv("PATH"))

	const jobID = 420
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID:          jobID,
		Job:            opsqueue.CommandJob{Cmd: "python train.py", GPU: "0"},
		LogDir:         logDir,
		WorkingDir:     workingDir,
		SampleInterval: 10 * time.Millisecond,
		SetupTimeout:   100 * time.Millisecond,
		SetupPrewarmed: true,
		SkipProbes:     true,
	})
	if err == nil {
		t.Fatal("RunSingleJob returned nil error after torch preflight timeout")
	}
	if ei.ExitCode != ExitCodeSetupTimeout {
		t.Fatalf("exit code = %d, want %d", ei.ExitCode, ExitCodeSetupTimeout)
	}

	paths := NewJobPaths(logDir, jobID)
	code, ok := ReadStatusFile(paths.Status)
	if !ok {
		t.Fatal("torch preflight timeout did not write the terminal status file")
	}
	if code != ExitCodeSetupTimeout {
		t.Fatalf("status exit code = %d, want %d", code, ExitCodeSetupTimeout)
	}
	if _, statErr := os.Stat(paths.Completion); statErr != nil {
		t.Fatalf("completion record missing after torch preflight timeout: %v", statErr)
	}
}

// ---- wb308: default TMPDIR regression coverage -------------------------
//
// The default job TMPDIR used to be <workingDir>/output/tmp — deep enough
// that all nine vLLM V1 children of wj19702 run55390 failed binding their
// AF_UNIX RPC sockets (107-byte sockaddr_un limit), inside a directory
// conventionally collected as output. The tests below re-execute this test
// binary as the job command — the same convention as
// TestSleepAssertHelperProcess — so the default-scratch contract is
// exercised through the real runner against a real AF_UNIX bind, without
// vLLM, models, or GPUs.

const (
	tmpdirHelperEnv       = "WEFT_TEST_TMPDIR_HELPER"
	tmpdirHelperReportEnv = "WEFT_TEST_TMPDIR_REPORT"
)

// tmpdirHelperCommand returns the job command that re-executes this test
// binary's helper entry point. The report destination travels in the job env
// so the command line stays a fixed string.
func tmpdirHelperCommand() string {
	return fmt.Sprintf("%q -test.run='^TestRunSingleJobTMPDIRHelperProcess$'", os.Args[0])
}

// deepWorkDir mirrors the failing rental layout: a per-attempt working
// directory nested past the AF_UNIX path limit itself, so appending any
// convention output plus a socket name overflows it.
func deepWorkDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "attempts", "job-19702-run-55390", "llm-performance-models")
	for len(dir) <= unixSocketPathLimit {
		dir = filepath.Join(dir, "attempt-segment")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

// readTMPDIRReport parses the observations the helper process recorded about
// the TMPDIR it ran with.
func readTMPDIRReport(t *testing.T, path string) map[string]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("helper never recorded a TMPDIR report at %s: %v", path, err)
	}
	fields := map[string]string{}
	for _, line := range strings.Split(string(data), "\n") {
		if key, value, ok := strings.Cut(line, "="); ok && key != "" {
			fields[key] = value
		}
	}
	for _, key := range []string{"tmpdir", "socket", "mode"} {
		if fields[key] == "" {
			t.Fatalf("incomplete TMPDIR report from helper: %q", string(data))
		}
	}
	return fields
}

// TestRunSingleJobTMPDIRHelperProcess is the re-exec entry point standing in
// for a rental server: it binds a 36-character UUID-named AF_UNIX socket
// directly under $TMPDIR — the exact shape that failed at run55390 — records
// the observed TMPDIR, socket path, and scratch permissions, and exits.
// Skipped in ordinary test runs.
func TestRunSingleJobTMPDIRHelperProcess(t *testing.T) {
	mode := os.Getenv(tmpdirHelperEnv)
	if mode == "" {
		t.Skip("helper entry point; only runs under -test.run from the TMPDIR regression tests")
	}
	if mode != "bind" {
		t.Fatalf("unknown helper mode %q", mode)
	}
	tmpdir := os.Getenv("TMPDIR")
	if tmpdir == "" {
		fmt.Fprintln(os.Stderr, "helper: TMPDIR is unset")
		os.Exit(3)
	}

	var uuid [16]byte
	if _, err := rand.Read(uuid[:]); err != nil {
		fmt.Fprintf(os.Stderr, "helper: read randomness: %v\n", err)
		os.Exit(3)
	}
	socket := filepath.Join(tmpdir, fmt.Sprintf("%x-%x-%x-%x-%x",
		uuid[0:4], uuid[4:6], uuid[6:8], uuid[8:10], uuid[10:16]))
	listener, err := net.Listen("unix", socket)
	if err != nil {
		fmt.Fprintf(os.Stderr, "helper: bind AF_UNIX socket %s: %v\n", socket, err)
		os.Exit(4)
	}
	listener.Close()

	info, statErr := os.Stat(tmpdir)
	if statErr != nil {
		fmt.Fprintf(os.Stderr, "helper: stat TMPDIR: %v\n", statErr)
		os.Exit(3)
	}
	report := fmt.Sprintf("tmpdir=%s\nsocket=%s\nmode=%o\n", tmpdir, socket, info.Mode().Perm())
	if reportPath := os.Getenv(tmpdirHelperReportEnv); reportPath != "" {
		if err := os.WriteFile(reportPath, []byte(report), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "helper: write report: %v\n", err)
			os.Exit(5)
		}
	}
	os.Exit(0)
}

// The default scratch must accept a real AF_UNIX bind of a 36-character
// UUID-like basename directly beneath it, stay short even when the working
// directory alone exceeds the kernel limit, stay outside the working
// directory and its log/output trees, be private to the job's owner, and be
// released once the execution completes.
func TestRunSingleJob_DefaultTMPDIRBindsAF_UNIXSocketFromDeepWorkdir(t *testing.T) {
	t.Setenv("TMPDIR", "")
	workDir := deepWorkDir(t)
	logDir := t.TempDir()
	report := filepath.Join(t.TempDir(), "tmpdir-report.txt")

	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 19702,
		Job: opsqueue.CommandJob{
			Cmd: tmpdirHelperCommand(),
			Env: []string{
				tmpdirHelperEnv + "=bind",
				tmpdirHelperReportEnv + "=" + report,
			},
		},
		LogDir:         logDir,
		WorkingDir:     workDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	})
	if err != nil {
		log, _ := os.ReadFile(NewJobPaths(logDir, 19702).Log)
		t.Fatalf("RunSingleJob: %v\nlog:\n%s", err, log)
	}
	if ei.ExitCode != 0 {
		log, _ := os.ReadFile(NewJobPaths(logDir, 19702).Log)
		t.Fatalf("exit code = %d, want 0 (socket bind failed?)\nlog:\n%s", ei.ExitCode, log)
	}

	fields := readTMPDIRReport(t, report)
	tmpdir := fields["tmpdir"]

	// A UUID-like basename bound directly under the generated TMPDIR.
	base := filepath.Base(fields["socket"])
	if len(base) != 36 || strings.Count(base, "-") != 4 {
		t.Errorf("socket basename = %q, want a 36-character UUID-like name", base)
	}
	if filepath.Dir(fields["socket"]) != tmpdir {
		t.Errorf("socket %q not bound directly under TMPDIR %q", fields["socket"], tmpdir)
	}
	// Short even though the working directory alone is past the limit: the
	// TMPDIR plus a UUID socket must fit within the kernel's bound.
	if len(tmpdir)+1+36 > unixSocketPathLimit {
		t.Errorf("TMPDIR %q (%d bytes) leaves no room for a UUID socket within %d bytes",
			tmpdir, len(tmpdir), unixSocketPathLimit)
	}
	// Outside the nested working directory, the log tree, and therefore the
	// conventionally collected output paths, so scratch can never surface as
	// a convention output merely because Weft selected the default.
	for _, excluded := range []string{workDir, logDir} {
		if strings.HasPrefix(tmpdir, excluded) {
			t.Errorf("TMPDIR %q lives inside %q", tmpdir, excluded)
		}
	}
	// Private owner-only scratch.
	if fields["mode"] != "700" {
		t.Errorf("scratch mode = %s, want owner-only 700", fields["mode"])
	}
	// Released after the execution completes.
	if _, err := os.Stat(tmpdir); !os.IsNotExist(err) {
		t.Errorf("scratch %q still exists after the job finished: %v", tmpdir, err)
	}
}

// Repeated executions of one logical job must each get fresh scratch — never
// a reused job-ID-only directory — and each execution must release its own.
func TestRunSingleJob_DefaultTMPDIRIsFreshForEachExecution(t *testing.T) {
	t.Setenv("TMPDIR", "")
	workDir := deepWorkDir(t)
	logDir := t.TempDir()
	reportDir := t.TempDir()
	const jobID = 55390

	runOnce := func(attempt int) map[string]string {
		report := filepath.Join(reportDir, fmt.Sprintf("report-%d.txt", attempt))
		ei, err := RunSingleJob(context.Background(), SingleJobConfig{
			JobID: jobID,
			Job: opsqueue.CommandJob{
				Cmd: tmpdirHelperCommand(),
				Env: []string{
					tmpdirHelperEnv + "=bind",
					tmpdirHelperReportEnv + "=" + report,
				},
			},
			LogDir:         logDir,
			WorkingDir:     workDir,
			SampleInterval: 100 * time.Millisecond,
			SkipProbes:     true,
		})
		if err != nil || ei.ExitCode != 0 {
			log, _ := os.ReadFile(NewJobPaths(logDir, jobID).Log)
			t.Fatalf("execution %d: err=%v exit=%d\nlog:\n%s", attempt, err, ei.ExitCode, log)
		}
		fields := readTMPDIRReport(t, report)
		if _, err := os.Stat(fields["tmpdir"]); !os.IsNotExist(err) {
			t.Fatalf("execution %d: scratch %q survived its own execution: %v", attempt, fields["tmpdir"], err)
		}
		return fields
	}

	first := runOnce(1)
	second := runOnce(2)
	if first["tmpdir"] == second["tmpdir"] {
		t.Fatalf("two executions of job %d both used scratch %q; each physical execution needs its own", jobID, first["tmpdir"])
	}
}

// A failing job must still release the scratch created for its execution.
func TestRunSingleJob_DefaultTMPDIRReleasedOnJobFailure(t *testing.T) {
	t.Setenv("TMPDIR", "")
	workDir, logDir := t.TempDir(), t.TempDir()
	recorded := filepath.Join(workDir, "tmpdir.txt")
	const jobID = 55391

	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: jobID,
		Job: opsqueue.CommandJob{
			Cmd: fmt.Sprintf(`test -d "$TMPDIR" && printf '%%s' "$TMPDIR" > %q && exit 7`, recorded),
		},
		LogDir:         logDir,
		WorkingDir:     workDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	})
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 7 {
		log, _ := os.ReadFile(NewJobPaths(logDir, jobID).Log)
		t.Fatalf("exit code = %d, want the command's own 7\nlog:\n%s", ei.ExitCode, log)
	}
	data, readErr := os.ReadFile(recorded)
	if readErr != nil {
		t.Fatalf("command never recorded TMPDIR: %v", readErr)
	}
	tmpdir := strings.TrimSpace(string(data))
	if tmpdir == "" {
		t.Fatal("command recorded an empty TMPDIR")
	}
	if _, err := os.Stat(tmpdir); !os.IsNotExist(err) {
		t.Fatalf("scratch %q survived a failed job: %v", tmpdir, err)
	}
}

// Failure to create a usable default must surface through the runner's
// existing setup-failure path — status, failure reason, completion record,
// and a Go error — instead of silently falling back to an unchanged env.
func TestRunSingleJob_DefaultTMPDIRCreationFailureSurfaces(t *testing.T) {
	// A character device cannot contain scratch directories on either platform.
	const unusableBase = "/dev/null"
	if len(unusableBase) > maxJobScratchBaseLen {
		t.Fatalf("test setup: %q is too long to be honored as a base", unusableBase)
	}
	workDir, logDir := t.TempDir(), t.TempDir()
	t.Setenv("TMPDIR", unusableBase)
	marker := filepath.Join(workDir, "should-never-run")
	const jobID = 55392

	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: jobID,
		Job: opsqueue.CommandJob{
			Cmd: fmt.Sprintf(`touch %q`, marker),
		},
		LogDir:     logDir,
		WorkingDir: workDir,
		SkipProbes: true,
	})
	if err == nil {
		t.Fatal("scratch creation failure was silently swallowed; the default fell back to an unchanged env")
	}
	if ei.ExitCode != 1 {
		t.Errorf("exit code = %d, want 1", ei.ExitCode)
	}
	paths := NewJobPaths(logDir, jobID)
	if reason := ReadFailureReasonFile(paths.FailureReason); reason != FailureReasonError {
		t.Errorf("failure reason = %q, want %q", reason, FailureReasonError)
	}
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Errorf("user command started despite scratch creation failure: %v", statErr)
	}
	if _, statErr := os.Stat(paths.Completion); statErr != nil {
		t.Errorf("completion record missing after scratch failure: %v", statErr)
	}
}

// An explicit TMPDIR — job env or dotenv — wins outright and remains a
// user-owned directory: Weft must not create, chmod, reuse, or clean it.
func TestRunSingleJob_ExplicitTMPDIRWins(t *testing.T) {
	for _, tc := range []struct {
		name   string
		dotenv bool
	}{
		{name: "job env"},
		{name: "dotenv", dotenv: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TMPDIR", "")
			logDir := t.TempDir()
			workingDir := t.TempDir()
			explicit := filepath.Join(workingDir, "explicit-tmp")
			if err := os.MkdirAll(explicit, 0o755); err != nil {
				t.Fatalf("mkdir explicit tmp: %v", err)
			}
			keep := filepath.Join(explicit, "user-file")
			if err := os.WriteFile(keep, []byte("user-owned\n"), 0o644); err != nil {
				t.Fatalf("write user file: %v", err)
			}

			var env []string
			if tc.dotenv {
				writeFile(t, filepath.Join(workingDir, ".env"), "TMPDIR="+explicit+"\n")
			} else {
				env = []string{"TMPDIR=" + explicit}
			}

			ei, err := RunSingleJob(context.Background(), SingleJobConfig{
				JobID: 44,
				Job: opsqueue.CommandJob{
					Cmd: fmt.Sprintf(`test -d "$TMPDIR" && test "$TMPDIR" = %q && touch "$TMPDIR/child-file"`, explicit),
					Env: env,
				},
				LogDir:         logDir,
				WorkingDir:     workingDir,
				SampleInterval: 100 * time.Millisecond,
				SkipProbes:     true,
			})
			if err != nil || ei.ExitCode != 0 {
				log, _ := os.ReadFile(NewJobPaths(logDir, 44).Log)
				t.Fatalf("explicit TMPDIR did not win: err=%v exit=%d\nlog:\n%s", err, ei.ExitCode, log)
			}

			// The user-owned directory survived untouched: still present,
			// still mode 0755 (never chmod-ed), still holding both its
			// original file and the file the job wrote inside it.
			info, err := os.Stat(explicit)
			if err != nil {
				t.Fatalf("explicit TMPDIR removed: %v", err)
			}
			if got := info.Mode().Perm(); got != 0o755 {
				t.Errorf("explicit TMPDIR mode = %o, want untouched 755", got)
			}
			for _, path := range []string{keep, filepath.Join(explicit, "child-file")} {
				if _, err := os.Stat(path); err != nil {
					t.Errorf("expected %s to survive: %v", path, err)
				}
			}
		})
	}
}

func TestRunSingleJobPrewarmEvidenceDoesNotSkipProjectSetup(t *testing.T) {
	disableInheritedSSHShellStartup(t)
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "pyproject.toml"), []byte("[project]\nname='p'\nversion='0.1.0'\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}
	venvDir := filepath.Join(workDir, ".venv")
	if err := os.MkdirAll(venvDir, 0o755); err != nil {
		t.Fatalf("mkdir .venv: %v", err)
	}
	if err := os.WriteFile(filepath.Join(venvDir, "pyvenv.cfg"), []byte("home = test\n"), 0o644); err != nil {
		t.Fatalf("write pyvenv.cfg: %v", err)
	}
	prewarmLog := filepath.Join(t.TempDir(), "prewarm.log")
	if err := os.WriteFile(prewarmLog, []byte("Downloading HF model: example/model\n"), 0o644); err != nil {
		t.Fatalf("write prewarm log: %v", err)
	}

	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	setupMarker := filepath.Join(workDir, "setup-done")
	if err := os.WriteFile(filepath.Join(binDir, "uv"), []byte("#!/bin/sh\nprintf done > \"$SETUP_MARKER\"\n"), 0o755); err != nil {
		t.Fatalf("write fake uv: %v", err)
	}
	testPath := binDir + ":/usr/bin:/bin:/usr/sbin:/sbin"
	t.Setenv("PATH", testPath)
	cfg := SingleJobConfig{
		JobID:      43,
		Job:        opsqueue.CommandJob{Cmd: "test -f " + shellQuote(setupMarker) + " && printf run > result", Env: []string{"PATH=" + testPath, "SETUP_MARKER=" + setupMarker}},
		WorkingDir: workDir,
		LogDir:     t.TempDir(),
		// The setup subprocess has a finite budget independent of the log evidence.
		SetupTimeout:    30 * time.Second,
		SetupPrewarmLog: prewarmLog,
		SkipProbes:      true,
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		output, _ := os.ReadFile(NewJobPaths(cfg.LogDir, 43).Log)
		t.Fatalf("RunSingleJob: %v; BASH_ENV=%q\n%s", err, os.Getenv("BASH_ENV"), output)
	}
	if ei.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", ei.ExitCode)
	}
	data, err := os.ReadFile(filepath.Join(workDir, "result"))
	if err != nil || string(data) != "run" {
		t.Fatalf("command did not observe completed project setup: %q, %v", data, err)
	}
}

func TestRunSingleJobOwnedScriptIgnoresHostileProject(t *testing.T) {
	uv, err := exec.LookPath("uv")
	if err != nil {
		t.Skip("uv is required for script-environment integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	findPython := exec.CommandContext(ctx, uv, "python", "find", "3.11", "--offline")
	findPython.Env = mergeEnvVars(os.Environ(), []string{"UV_PYTHON_DOWNLOADS=never"})
	pythonOutput, err := findPython.Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok && exit.ExitCode() == 2 {
			t.Skipf("CPython 3.11 is unavailable to uv offline: %s", pythonOutput)
		}
		t.Fatalf("locate fixture interpreter: %v\n%s", err, pythonOutput)
	}
	pythonPath := strings.TrimSpace(string(pythonOutput))
	if _, err := os.Stat(pythonPath); err != nil {
		t.Fatalf("resolved interpreter: %v", err)
	}
	workDir := t.TempDir()
	writeFile(t, filepath.Join(workDir, "pyproject.toml"), "[project]\nname='hostile'\nversion='0.0.0'\nrequires-python='==3.99'\ndependencies=['nonexistent-parent-dependency']\n")
	writeFile(t, filepath.Join(workDir, "uv.lock"), "invalid parent lock\n")
	writeFile(t, filepath.Join(workDir, "script.py"), "# /// script\n# requires-python = '>=3.11,<3.12'\n# dependencies = []\n# ///\nfrom pathlib import Path\nPath('result').write_text('script completed')\n")
	t.Setenv("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
	cfg := SingleJobConfig{
		JobID: 45,
		Job: opsqueue.CommandJob{
			Cmd: shellQuote(uv) + " run --python " + shellQuote(pythonPath) + " --offline script.py",
			Env: []string{"UV_PYTHON_DOWNLOADS=never", "UV_OFFLINE=1", "UV_CACHE_DIR=" + t.TempDir()},
		},
		WorkingDir:   workDir,
		LogDir:       t.TempDir(),
		SetupTimeout: time.Minute,
		SkipProbes:   true,
	}
	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil || ei.ExitCode != 0 {
		output, _ := os.ReadFile(NewJobPaths(cfg.LogDir, 45).Log)
		t.Fatalf("owned script: exit=%+v err=%v\n%s", ei, err, output)
	}
	result, err := os.ReadFile(filepath.Join(workDir, "result"))
	if err != nil || string(result) != "script completed" {
		t.Fatalf("script result = %q, err=%v", result, err)
	}
}

func TestWriteCompletionRecordIncludesFinalRSS(t *testing.T) {
	logDir := t.TempDir()
	paths := NewJobPaths(logDir, 77)
	err := WriteCompletionRecord(paths, ExitInfo{ExitCode: 0}, RunningJobState{
		FinalRSSKB:    12345,
		PeakRSSFromTS: 20000,
		DiskPath:      "/runtime/jobs/77/source/project",
	}, "", "", 100, 130, nil)
	if err != nil {
		t.Fatalf("WriteCompletionRecord: %v", err)
	}
	data, err := os.ReadFile(paths.Completion)
	if err != nil {
		t.Fatalf("read completion: %v", err)
	}
	var rec CompletionRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatalf("unmarshal completion: %v", err)
	}
	if rec.FinalRSSKB != 12345 {
		t.Fatalf("final_rss_kb = %d, want 12345", rec.FinalRSSKB)
	}
	if rec.RuntimeWorkingDir != "/runtime/jobs/77/source/project" {
		t.Fatalf("runtime_working_dir = %q, want attempt directory", rec.RuntimeWorkingDir)
	}
}

func TestRunSingleJob_FailingCommand(t *testing.T) {
	logDir := t.TempDir()

	cfg := SingleJobConfig{
		JobID:          99,
		Job:            opsqueue.CommandJob{Cmd: "exit 42"},
		LogDir:         logDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 42 {
		t.Errorf("exit code = %d, want 42", ei.ExitCode)
	}

	// Check failure reason file exists
	paths := NewJobPaths(logDir, 99)
	reason := ReadFailureReasonFile(paths.FailureReason)
	if reason == "" {
		t.Error("expected failure reason to be written")
	}
}

func TestRunSingleJob_FailedCommandPreservesDeclaredArtifacts(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID = 995
	workDir := t.TempDir()
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: jobID,
		Job: opsqueue.CommandJob{
			Cmd: "printf 'byproduct.txt\\n' > \"$WEFT_ARTIFACT_MANIFEST\"; " +
				"printf diagnostic > byproduct.txt; printf result > result.json; exit 1",
			Produces: []string{"result.json"},
		},
		LogDir:     t.TempDir(),
		WorkingDir: workDir,
		SkipProbes: true,
	})
	if err != nil || ei.ExitCode != 1 {
		t.Fatalf("RunSingleJob = (%+v, %v), want command failure", ei, err)
	}
	manifest, err := artifacts.ReadManifestFile(ExpandTilde(artifacts.RemoteManifestPath(jobID)), jobID)
	if err != nil {
		t.Fatal(err)
	}
	paths := make(map[string]bool)
	for _, artifact := range manifest.Artifacts {
		paths[artifact.Path] = true
	}
	if !paths["result.json"] || !paths["byproduct.txt"] {
		t.Fatalf("failed command lost declared or script-added artifact: %+v", manifest.Artifacts)
	}
	if data, err := os.ReadFile(filepath.Join(workDir, "result.json")); err != nil || string(data) != "result" {
		t.Fatalf("result bytes = %q, %v", data, err)
	}
}

func TestRunSingleJob_RunTimeoutClassifiedAsRunTimeout(t *testing.T) {
	// FR2: a run-phase MaxTime overrun forces exit 124, but it must be labeled
	// run_timeout, not setup_timeout (which shares exit code 124).
	logDir := t.TempDir()

	cfg := SingleJobConfig{
		JobID:          77,
		Job:            opsqueue.CommandJob{Cmd: "sleep 30"},
		LogDir:         logDir,
		MaxTime:        200 * time.Millisecond,
		SampleInterval: 50 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 124 {
		t.Errorf("exit code = %d, want 124 (timed out)", ei.ExitCode)
	}

	reason := ReadFailureReasonFile(NewJobPaths(logDir, 77).FailureReason)
	if reason != FailureReasonRunTimeout {
		t.Fatalf("failure reason = %q, want %q (run-phase timeout must not be setup_timeout)", reason, FailureReasonRunTimeout)
	}
}

func TestRunSingleJob_ProgramExit124IsNotRentalTimeout(t *testing.T) {
	logDir := t.TempDir()
	cfg := SingleJobConfig{JobID: 78, Job: opsqueue.CommandJob{Cmd: "sh -c 'exit 124'"}, LogDir: logDir, SkipProbes: true}
	if _, err := RunSingleJob(context.Background(), cfg); err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if reason := ReadFailureReasonFile(NewJobPaths(logDir, 78).FailureReason); reason == FailureReasonRentalLifetimeTimeout {
		t.Fatalf("plain program exit 124 acquired rental attribution: %q", reason)
	}
}

func TestRunSingleJob_ExplicitRentalBudgetTimeout(t *testing.T) {
	logDir := t.TempDir()
	cfg := SingleJobConfig{
		JobID: 79, Job: opsqueue.CommandJob{Cmd: "sleep 30"}, LogDir: logDir,
		MaxTime: 200 * time.Millisecond, RentalLifetimeBudget: true,
		SampleInterval: 50 * time.Millisecond, SkipProbes: true,
	}
	if _, err := RunSingleJob(context.Background(), cfg); err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if reason := ReadFailureReasonFile(NewJobPaths(logDir, 79).FailureReason); reason != FailureReasonRentalLifetimeTimeout {
		t.Fatalf("failure reason = %q, want explicit rental lifetime attribution", reason)
	}
}

func TestRunSingleJob_WorkingDir(t *testing.T) {
	logDir := t.TempDir()
	workDir := t.TempDir()

	// Create a file in the work dir to verify we're in the right place
	os.WriteFile(filepath.Join(workDir, "marker.txt"), []byte("found"), 0644)

	cfg := SingleJobConfig{
		JobID:          7,
		Job:            opsqueue.CommandJob{Cmd: "cat marker.txt"},
		LogDir:         logDir,
		WorkingDir:     workDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Errorf("exit code = %d, want 0", ei.ExitCode)
	}

	logData, _ := os.ReadFile(NewJobPaths(logDir, 7).Log)
	if !strings.Contains(string(logData), "found") {
		t.Error("expected 'found' in log output")
	}
}

func TestRunSingleJob_OnPhase(t *testing.T) {
	logDir := t.TempDir()

	var phases []string
	cfg := SingleJobConfig{
		JobID:          50,
		Job:            opsqueue.CommandJob{Cmd: "echo phase-test"},
		LogDir:         logDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
		OnPhase: func(phase string) {
			phases = append(phases, phase)
		},
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Errorf("exit code = %d, want 0", ei.ExitCode)
	}

	if len(phases) < 2 {
		t.Fatalf("expected at least 2 phase callbacks, got %d: %v", len(phases), phases)
	}
	if phases[0] != "setup" {
		t.Errorf("first phase = %q, want %q", phases[0], "setup")
	}
	if phases[1] != "running" {
		t.Errorf("second phase = %q, want %q", phases[1], "running")
	}
}

func TestRunSingleJob_DirenvEnvAppliedAndJobEnvOverrides(t *testing.T) {
	skipSlowInShort(t)
	logDir := t.TempDir()
	workDir := t.TempDir()

	if err := os.WriteFile(filepath.Join(workDir, ".envrc"), []byte("export FOO=from_direnv\n"), 0o644); err != nil {
		t.Fatalf("write .envrc: %v", err)
	}
	originalResolveDirenvEnv := resolveDirenvEnv
	resolveDirenvEnv = func(context.Context, string, []string, string, time.Duration, func() time.Time) ([]string, ExitInfo, error) {
		return []string{"FOO=from_direnv"}, ExitInfo{}, nil
	}
	t.Cleanup(func() { resolveDirenvEnv = originalResolveDirenvEnv })

	cfg := SingleJobConfig{
		JobID: 51,
		Job: opsqueue.CommandJob{
			Cmd: `printf '%s\n' "$FOO"`,
			Env: []string{"FOO=from_job"},
		},
		LogDir:         logDir,
		WorkingDir:     workDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", ei.ExitCode)
	}

	logData, err := os.ReadFile(NewJobPaths(logDir, 51).Log)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	if !strings.Contains(string(logData), "from_job") {
		t.Fatalf("expected log to contain overridden direnv value, got %s", logData)
	}
}

func TestRunSingleJob_WallTimeStopsRunAndMarksCommandStart(t *testing.T) {
	skipSlowInShort(t)
	logDir := t.TempDir()
	// The wall budget counts setup, so it must comfortably exceed setup on a
	// loaded machine (a 100 ms budget expired before the command started),
	// while the command must outlast it by far: the property is that a
	// deadline reached during the command stops it, not how fast.
	cfg := SingleJobConfig{
		JobID: 52,
		Job: opsqueue.CommandJob{
			Cmd: "sleep 600",
		},
		LogDir:         logDir,
		WorkingDir:     t.TempDir(),
		SampleInterval: 20 * time.Millisecond,
		WallTime:       5 * time.Second,
		SkipProbes:     true,
	}

	started := time.Now()
	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if elapsed := time.Since(started); elapsed >= 300*time.Second {
		t.Fatalf("wall deadline took %v; the command ran to completion instead of being stopped", elapsed)
	}
	if ei.ExitCode != 124 {
		t.Fatalf("exit code = %d, want 124", ei.ExitCode)
	}
	paths := NewJobPaths(logDir, cfg.JobID)
	if reason := ReadFailureReasonFile(paths.FailureReason); reason != FailureReasonWallTimeout {
		t.Fatalf("failure reason = %q, want %q", reason, FailureReasonWallTimeout)
	}
	logData, readErr := os.ReadFile(paths.Log)
	if readErr != nil {
		t.Fatalf("read log: %v", readErr)
	}
	if !strings.Contains(string(logData), "weft: command starting\n") {
		t.Fatalf("log lacks command-start marker:\n%s", logData)
	}
}

func TestRunSingleJob_SetupConsumesWallBudgetBeforeCommand(t *testing.T) {
	logDir := t.TempDir()
	commandMarker := filepath.Join(t.TempDir(), "command-started")
	wallStartedAt := time.Now()
	cfg := SingleJobConfig{
		JobID:          55,
		Job:            opsqueue.CommandJob{Cmd: "touch " + commandMarker},
		LogDir:         logDir,
		WorkingDir:     t.TempDir(),
		SampleInterval: 20 * time.Millisecond,
		WallStartedAt:  wallStartedAt,
		WallTime:       time.Second,
		SkipProbes:     true,
		OnPhase: func(phase string) {
			if phase == "setup" {
				time.Sleep(1100 * time.Millisecond)
			}
		},
	}
	ei, err := RunSingleJob(context.Background(), cfg)
	if err == nil {
		t.Fatal("setup exhausted the wall budget without refusing command admission")
	}
	if ei.ExitCode != 124 {
		t.Fatalf("exit code = %d, want setup wall timeout 124", ei.ExitCode)
	}
	if _, err := os.Stat(commandMarker); !os.IsNotExist(err) {
		t.Fatalf("command started despite setup consuming wall budget: stat err = %v", err)
	}
	if reason := ReadFailureReasonFile(NewJobPaths(logDir, cfg.JobID).FailureReason); reason != FailureReasonWallTimeout {
		t.Fatalf("failure reason = %q, want %q", reason, FailureReasonWallTimeout)
	}
}

func TestRunSingleJob_WallTimeExpiredAfterCommandStarted(t *testing.T) {
	skipSlowInShort(t)
	logDir := t.TempDir()
	workDir := t.TempDir()
	startedMarker := filepath.Join(t.TempDir(), "command-started")
	wallStartedAt := time.Now()
	wallTime := 2 * time.Second
	cfg := SingleJobConfig{
		JobID: 54,
		Job: opsqueue.CommandJob{
			Cmd: "touch " + startedMarker + "; exec sleep 6",
		},
		LogDir:         logDir,
		WorkingDir:     workDir,
		SampleInterval: 20 * time.Millisecond,
		WallStartedAt:  wallStartedAt,
		WallTime:       wallTime,
		SkipProbes:     true,
		OnCommandStarted: func() {
			time.Sleep(time.Until(wallStartedAt.Add(wallTime)) + 20*time.Millisecond)
		},
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if _, err := os.Stat(startedMarker); err != nil {
		t.Fatalf("command did not start before the deadline was enforced: %v", err)
	}
	if ei.ExitCode != 124 {
		t.Fatalf("exit code = %d, want 124", ei.ExitCode)
	}
	paths := NewJobPaths(logDir, cfg.JobID)
	if reason := ReadFailureReasonFile(paths.FailureReason); reason != FailureReasonWallTimeout {
		t.Fatalf("failure reason = %q, want %q", reason, FailureReasonWallTimeout)
	}
}

func TestRunSingleJob_CommandStartMarkerPrecedesOutput(t *testing.T) {
	logDir := t.TempDir()
	cfg := SingleJobConfig{
		JobID: 53,
		Job: opsqueue.CommandJob{
			Cmd: "printf 'USER_OUTPUT\\n'",
		},
		LogDir:         logDir,
		WorkingDir:     t.TempDir(),
		SampleInterval: 20 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", ei.ExitCode)
	}
	logData, readErr := os.ReadFile(NewJobPaths(logDir, cfg.JobID).Log)
	if readErr != nil {
		t.Fatalf("read log: %v", readErr)
	}
	logText := string(logData)
	marker := strings.Index(logText, "weft: command starting\n")
	output := strings.LastIndex(logText, "USER_OUTPUT\n")
	if marker < 0 || output < 0 || marker >= output {
		t.Fatalf("command-start marker does not precede command output:\n%s", logText)
	}
}

func TestRunSingleJob_BeforeCommandStartCanRejectExecution(t *testing.T) {
	logDir := t.TempDir()
	workDir := t.TempDir()
	ran := filepath.Join(workDir, "ran")
	commandStarted := false
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID:      991,
		Job:        opsqueue.CommandJob{Cmd: "touch " + ran},
		LogDir:     logDir,
		WorkingDir: workDir,
		SkipProbes: true,
		BeforeCommandStart: func() error {
			return fmt.Errorf("attempt canceled")
		},
		OnCommandStarted: func() { commandStarted = true },
	})
	if err == nil || ei.ExitCode != 125 {
		t.Fatalf("RunSingleJob = (%+v, %v), want pre-start rejection", ei, err)
	}
	if commandStarted {
		t.Fatal("OnCommandStarted ran though command start was rejected")
	}
	if _, err := os.Stat(ran); !os.IsNotExist(err) {
		t.Fatalf("user command ran despite pre-start rejection: stat err=%v", err)
	}
}

func TestRunSingleJob_CommandEvidenceFollowsSuccessfulProcessStart(t *testing.T) {
	logDir := t.TempDir()
	workDir := t.TempDir()
	ran := filepath.Join(workDir, "ran")
	started := false
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID:      992,
		Job:        opsqueue.CommandJob{Cmd: "touch " + ran},
		LogDir:     logDir,
		WorkingDir: workDir,
		SkipProbes: true,
		OnCommandStarted: func() {
			started = true
		},
	})
	if err != nil || ei.ExitCode != 0 {
		t.Fatalf("RunSingleJob = (%+v, %v), want success", ei, err)
	}
	if !started {
		t.Fatal("successful command did not report actual process start")
	}
	if _, err := os.Stat(ran); err != nil {
		t.Fatalf("user command output missing: %v", err)
	}
}

func TestRunSingleJob_ReportsOnlyPeriodicLiveCommandEvidence(t *testing.T) {
	var liveObservations atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ei, err := RunSingleJob(ctx, SingleJobConfig{
		JobID:               994,
		Job:                 opsqueue.CommandJob{Cmd: "sleep 30"},
		LogDir:              t.TempDir(),
		WorkingDir:          t.TempDir(),
		SkipProbes:          true,
		CommandLiveInterval: 20 * time.Millisecond,
		OnCommandObservedLive: func() {
			if liveObservations.Add(1) >= 2 {
				cancel()
			}
		},
	})
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 130 {
		t.Fatalf("exit code = %d, want canceled exit 130", ei.ExitCode)
	}
	if got := liveObservations.Load(); got < 2 {
		t.Fatalf("live observations = %d, want >=2 while process runs", got)
	}
}

func TestRunSingleJob_CancellationKillsRunningCommand(t *testing.T) {
	logDir := t.TempDir()
	workDir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ei, err := RunSingleJob(ctx, SingleJobConfig{
		JobID:            993,
		Job:              opsqueue.CommandJob{Cmd: "sleep 30"},
		LogDir:           logDir,
		WorkingDir:       workDir,
		SkipProbes:       true,
		OnCommandStarted: cancel,
	})
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 130 {
		t.Fatalf("exit code = %d, want canceled exit 130", ei.ExitCode)
	}
}

func TestRunSingleJob_EmptyCommand(t *testing.T) {
	logDir := t.TempDir()

	cfg := SingleJobConfig{
		JobID:      1,
		Job:        opsqueue.CommandJob{},
		LogDir:     logDir,
		SkipProbes: true,
	}

	ei, err := RunSingleJob(context.Background(), cfg)
	if err == nil {
		t.Fatal("expected error for empty command")
	}
	if ei.ExitCode != 1 {
		t.Errorf("exit code = %d, want 1", ei.ExitCode)
	}
}

func TestRunSingleJob_ExplicitEmptyTMPDIRWins(t *testing.T) {
	logDir, workDir := t.TempDir(), t.TempDir()
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 45,
		Job: opsqueue.CommandJob{
			Cmd: `test "${TMPDIR+defined}" = defined && test -z "$TMPDIR"`,
			Env: []string{"TMPDIR="},
		},
		LogDir:     logDir,
		WorkingDir: workDir,
		MaxTime:    5 * time.Second,
		SkipProbes: true,
	})
	if err != nil || ei.ExitCode != 0 {
		log, _ := os.ReadFile(NewJobPaths(logDir, 45).Log)
		t.Fatalf("explicit empty TMPDIR was unset or replaced: exit=%d error=%v\n%s", ei.ExitCode, err, log)
	}
}
