package runner

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placement"
)

const (
	torchPreflightPythonStartedMarker = "weft: torch preflight: python started"
	torchPreflightTorchImportedMarker = "weft: torch preflight: torch imported"
)

// torchPreflightPythonCode is the snippet we run before the user command on
// GPU-using torch jobs. It requires CUDA to be available, initializes it, and
// performs a tiny device allocation so driver/runtime mismatches fail before
// the user script can silently fall back to CPU.
const torchPreflightPythonCode = `import sys; print('` + torchPreflightPythonStartedMarker + `', flush=True); import torch; print('` + torchPreflightTorchImportedMarker + `', flush=True); sys.exit('torch.cuda.is_available() is false') if not torch.cuda.is_available() else None; torch.cuda.init(); torch.zeros(1, device='cuda').sum().item(); torch.cuda.synchronize(); print('weft: torch preflight ok')`

const torchPreflightCommand = `python -c "` + torchPreflightPythonCode + `"`

// torchPreflightTimeout bounds checks whose runtime environment is already
// prepared. Creating a PEP 723 script environment uses the setup budget
// instead; dependency installation is setup work, not probe latency.
const torchPreflightTimeout = 30 * time.Second

// TorchPreflightFailureStage identifies the furthest runner-owned boundary
// reached before the preflight failed. It deliberately depends only on stable
// Weft markers, not on uv, Python, or torch error prose.
type TorchPreflightFailureStage string

const (
	TorchPreflightFailureEnvironment TorchPreflightFailureStage = "environment"
	TorchPreflightFailureTorchImport TorchPreflightFailureStage = "torch_import"
	TorchPreflightFailureCUDA        TorchPreflightFailureStage = "cuda"
)

// preflightEnv builds the env for the `bash -lc` preflight invocation. It
// merges os.Environ() under the job's envVars so HOME (and other
// parent-process env) reaches the login shell. Without HOME, bash -lc
// cannot resolve ~/.profile, the snippet that adds ~/.local/bin to PATH
// never runs, and `uv` — installed at $HOME/.local/bin/uv on the cloud
// pytorch image — is unreachable, producing a spurious exit 127 even
// though uv is on disk. Job-specified env still overrides parent env
// (mergeEnvVars is last-writer-wins, and envVars is the overlay).
func preflightEnv(envVars []string) []string {
	return mergeEnvVars(os.Environ(), envVars)
}

// runTorchPreflight runs a small Python snippet that imports torch and
// initializes CUDA. On failure, the command's stderr is appended to the
// job log and captured alongside runner-owned stage markers. Returns an empty
// stage on success and the furthest reached stage on failure, including
// timeout. Timeouts fail closed because continuing would bypass the CUDA gate.
//
// The preflight uses `uv run --no-sync` when uv.lock is present so the
// project's resolved torch is exercised (not whatever happens to be on
// the system PATH). Otherwise it uses the image interpreter, accepting
// either `python` or `python3` because several cloud base images ship only
// the latter.
func runTorchPreflight(jobID int64, workingDir, jobCommand string, envVars []string, paths JobPaths, setupTimeout time.Duration) (ExitInfo, TorchPreflightFailureStage, error) {
	deadline := torchPreflightDeadline(workingDir, jobCommand, setupTimeout)
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()

	cmdStr := torchPreflightShellCommand(workingDir, jobCommand)
	appendSetupLog(paths.Log, []byte("weft: torch preflight: "+cmdStr+"\n"))

	env := preflightEnv(envVars)
	cmd := exec.CommandContext(ctx, "bash", "-lc", restoreJobPath(env)+cmdStr)
	cmd.Dir = workingDir
	cmd.Env = env
	var output bytes.Buffer
	var commandOutput io.Writer = &output
	logFile, openErr := os.OpenFile(paths.Log, os.O_APPEND|os.O_WRONLY, 0o644)
	if openErr == nil {
		defer logFile.Close()
		commandOutput = io.MultiWriter(logFile, &output)
	}
	cmd.Stdout = commandOutput
	cmd.Stderr = commandOutput

	runErr := cmd.Run()
	if runErr == nil {
		return ExitInfo{}, "", nil
	}
	if ctx.Err() == context.DeadlineExceeded {
		stage := torchPreflightFailureStage(output.String())
		ei := ExitInfo{ExitCode: 124}
		appendSetupLog(paths.Log, []byte(fmt.Sprintf("weft: torch preflight timed out during %s stage after %s\n", stage, deadline)))
		return ei, stage, fmt.Errorf("torch preflight timed out during %s stage after %s: %w", stage, deadline, ctx.Err())
	}
	ei := ExtractExitInfo(runErr)
	if ei.ExitCode == 0 {
		ei.ExitCode = 1
	}
	stage := torchPreflightFailureStage(output.String())
	return ei, stage, fmt.Errorf("torch preflight failed during %s stage (exit %d): %w", stage, ei.ExitCode, runErr)
}

// restoreJobPath returns a shell prefix that re-exports env's PATH. The
// preflight runs under a login shell, whose profiles can rebuild PATH
// (runpod/base's drops ~/.local/bin, where the rental bootstrap installs uv),
// while the job command runs under `bash -c` with env unchanged. Restoring
// the job's own PATH after the profiles makes the preflight find the same uv
// and python the job will, without adding directories of its own.
func restoreJobPath(env []string) string {
	path := ""
	for _, entry := range env {
		if value, ok := strings.CutPrefix(entry, "PATH="); ok {
			path = value
		}
	}
	if path == "" {
		return ""
	}
	return "export PATH=" + shellQuote(path) + "; "
}

func torchPreflightDeadline(workingDir, jobCommand string, setupTimeout time.Duration) time.Duration {
	if len(torchPreflightScriptDeps(workingDir, jobCommand)) > 0 {
		if setupTimeout > 0 {
			return setupTimeout
		}
		return inventory.DefaultSetupTimeout
	}
	if setupTimeout > 0 && setupTimeout < torchPreflightTimeout {
		return setupTimeout
	}
	return torchPreflightTimeout
}

// classifyTorchCUDAProbe only condemns placement with positive, recorded
// evidence. A missing or failed observation must not invent a driver version.
func classifyTorchCUDAProbe(probe *compat.GPUProbe, floor int, dir, command string, devices ...string) (string, string) {
	if probe == nil || probe.Status != "ok" || probe.DriverMajor() == 0 {
		detail := "torch CUDA preflight: bootstrap driver unknown"
		if probe != nil && probe.Error != "" {
			detail += " (" + probe.Error + ")"
		}
		return db.FailureReasonInfraTorchPreflightFailed, detail
	}
	if floor > 0 && probe.DriverMajor() < floor {
		return db.FailureReasonTorchPreflightPlacementDefect, fmt.Sprintf("torch CUDA preflight: placement defect: host driver %s below required >=%d", probe.DriverVersion, floor)
	}
	minCap := placement.MinComputeCapForJob(dir)
	maxCap := dataloc.ResolveJobTorchMaxComputeCapForPersistence(dir, command)
	if maxCap == dataloc.MaxComputeCapAny {
		maxCap = ""
	}
	if minCap != "" || maxCap != "" {
		for index, gpu := range probe.GPUs {
			if len(devices) > 0 {
				assigned := false
				for _, device := range devices {
					if device == fmt.Sprint(index) {
						assigned = true
						break
					}
				}
				if !assigned {
					continue // Unmapped device IDs are not positive arch evidence.
				}
			}
			if minCap != "" && placement.CompareComputeCap(gpu.ComputeCapability, minCap) < 0 || maxCap != "" && placement.CompareComputeCap(gpu.ComputeCapability, maxCap) > 0 {
				return db.FailureReasonTorchPreflightPlacementDefect, fmt.Sprintf("torch CUDA preflight: placement defect: GPU %s (sm_%s) outside torch arch range %s..%s", gpu.Name, gpu.ComputeCapability, minCap, maxCap)
			}
		}
	}
	return db.FailureReasonInfraTorchPreflightFailed, fmt.Sprintf("torch CUDA preflight: host driver %s (CUDA driver API %s) meets driver floor >=%d; treating as host infrastructure", probe.DriverVersion, probe.CUDADriverVersion, floor)
}

func torchPreflightFailureStage(output string) TorchPreflightFailureStage {
	if outputHasLine(output, torchPreflightTorchImportedMarker) {
		return TorchPreflightFailureCUDA
	}
	if outputHasLine(output, torchPreflightPythonStartedMarker) {
		return TorchPreflightFailureTorchImport
	}
	return TorchPreflightFailureEnvironment
}

func outputHasLine(output, marker string) bool {
	for line := range strings.SplitSeq(output, "\n") {
		if strings.TrimSpace(line) == marker {
			return true
		}
	}
	return false
}

func torchPreflightShellCommand(workingDir, jobCommand string) string {
	if scriptDeps := torchPreflightScriptDeps(workingDir, jobCommand); len(scriptDeps) > 0 {
		var b strings.Builder
		b.WriteString("uv run --isolated")
		// The invocation ends in `python -c`, not the script path, so uv has
		// no script from which to read requires-python and would otherwise
		// select the image's uv default. The job's own `uv run script.py`
		// honors this bound; the preflight standing in for it must select
		// the same interpreter.
		if requiresPython := dataloc.ScanScriptRequiresPython(workingDir, jobCommand); requiresPython != "" {
			b.WriteString(" --python ")
			b.WriteString(shellQuote(requiresPython))
		}
		for _, dep := range scriptDeps {
			b.WriteString(" --with ")
			b.WriteString(shellQuote(dep))
		}
		b.WriteString(" ")
		b.WriteString(torchPreflightCommand)
		return b.String()
	}
	if dataloc.HasUVLock(workingDir) {
		// `uv run` arranges the project's resolved interpreter without
		// re-running setup. --no-sync is set explicitly here in case the
		// preflight runs before uvRunEnvAdditions has appended UV_NO_SYNC=1
		// to the job env; the two are redundant when both are present.
		return `uv run --no-sync ` + torchPreflightCommand
	}
	return `if command -v python >/dev/null 2>&1; then python -c "` + torchPreflightPythonCode + `"; elif command -v python3 >/dev/null 2>&1; then python3 -c "` + torchPreflightPythonCode + `"; else echo "weft: torch preflight: neither python nor python3 found" >&2; exit 127; fi`
}

func shouldRunTorchPreflight(workingDir, jobCommand string, scriptMeta *dataloc.ScriptMeta) bool {
	if len(torchPreflightScriptDeps(workingDir, jobCommand)) > 0 {
		return true
	}
	if scriptMeta != nil && scriptMeta.Isolated {
		return false
	}
	// The project environment is not this command's environment. Setup already
	// declined to populate it (SetupSkipReason, decision 0023), so probing it
	// would import from an empty venv and fail by construction. A script that
	// declares torch itself is served by the script-deps branch above; one that
	// declares none — an orchestrator shelling out to an inner PEP 723 script,
	// say — has no torch to probe ahead of time and must not be blocked on it.
	if dataloc.DirectUVRunPEP723Script(workingDir, jobCommand) != "" {
		return false
	}
	runtime, _ := placement.ResolveEffectiveRuntime(workingDir, jobCommand, placement.EffectiveRuntimeOptions{FloorMode: placement.RuntimeFloorFamily})
	if placement.RuntimeImageOwnsTorch(runtime.Image) {
		return false
	}
	return dataloc.JobUsesTorch(workingDir, jobCommand)
}

func torchPreflightScriptDeps(workingDir, jobCommand string) []string {
	deps := dataloc.ScanScriptDependencies(workingDir, jobCommand)
	if len(deps) == 0 {
		return nil
	}
	parsed := dataloc.ParseDepSpecs(deps)
	if !dataloc.ScriptUsesTorch(workingDir, jobCommand) && dataloc.LibraryMinCUDAFromDeps(parsed) == "" {
		return nil
	}
	out := make([]string, 0, len(deps))
	for _, dep := range deps {
		dep = strings.TrimSpace(dep)
		if dep != "" {
			out = append(out, dep)
		}
	}
	return out
}

func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
