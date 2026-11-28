package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/sysload"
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
// prepared. UV environment synchronization uses the setup budget instead:
// dependency installation is setup work, not probe latency.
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

// runTorchPreflight runs a small Python snippet that imports torch and
// initializes CUDA. On failure, the command's stderr is appended to the
// job log and captured alongside runner-owned stage markers. Returns an empty
// stage on success and the furthest reached stage on failure, including
// timeout. Timeouts fail closed because continuing would bypass the CUDA gate.
//
// The probe follows the environment the submitted command can import.
func runTorchPreflight(jobID int64, workingDir, jobCommand string, envVars []string, paths JobPaths, setupTimeout time.Duration) (ExitInfo, TorchPreflightFailureStage, error) {
	return runTorchPreflightLive(context.Background(), jobID, workingDir, jobCommand, envVars, paths, setupTimeout, nil)
}

func runTorchPreflightLive(ctx context.Context, jobID int64, workingDir, jobCommand string, envVars []string, paths JobPaths, setupTimeout time.Duration, spendDeadline func() time.Time) (ExitInfo, TorchPreflightFailureStage, error) {
	deadline := torchPreflightDeadline(workingDir, jobCommand, setupTimeout)
	ctx, finishPhase := WithPhaseLimits(ctx, deadline, spendDeadline)
	defer finishPhase()
	if ctx.Err() != nil {
		ei, err := phaseExit(ctx)
		return ei, TorchPreflightFailureEnvironment, err
	}

	cmdStr, cleanup, err := prepareTorchPreflightCommand(workingDir, jobCommand)
	if err != nil {
		return ExitInfo{ExitCode: 1}, TorchPreflightFailureEnvironment, err
	}
	defer func() {
		if cleanup != nil {
			cleanup()
		}
	}()
	appendSetupLog(paths.Log, []byte("weft: torch preflight: checking submitted Python environment\n"))

	cmd := exec.Command("bash", "-c", cmdStr)
	cmd.Dir = workingDir
	cmd.Env = mergeEnvVars(os.Environ(), envVars)
	var output bytes.Buffer
	var commandOutput io.Writer = &output
	logFile, openErr := os.OpenFile(paths.Log, os.O_APPEND|os.O_WRONLY, 0o644)
	if openErr == nil {
		defer logFile.Close()
		commandOutput = io.MultiWriter(logFile, &output)
	}
	cmd.Stdout = commandOutput
	cmd.Stderr = commandOutput

	runErr := runOwnedPhase(ctx, cmd)
	if errors.Is(runErr, ErrPhysicalStopUnknown) {
		// The adjacent probe is still in use. Preserve it on unknown stop.
		cleanup = nil
		return ExtractExitInfo(runErr), TorchPreflightFailureEnvironment, runErr
	}
	if ctx.Err() != nil {
		ei, err := phaseExit(ctx)
		return ei, torchPreflightFailureStage(output.String()), err
	}
	if runErr == nil {
		return ExitInfo{}, "", nil
	}
	ei := ExtractExitInfo(runErr)
	if ei.ExitCode == 0 {
		ei.ExitCode = 1
	}
	stage := torchPreflightFailureStage(output.String())
	return ei, stage, fmt.Errorf("torch preflight failed during %s stage (exit %d): %w", stage, ei.ExitCode, runErr)
}

func torchPreflightDeadline(workingDir, jobCommand string, setupTimeout time.Duration) time.Duration {
	if len(torchPreflightScriptDeps(workingDir, jobCommand)) > 0 || dataloc.UVRunMayPrepareEnvironment(jobCommand) {
		if setupTimeout > 0 {
			return setupTimeout
		}
		return inventory.DefaultSetupTimeout
	}
	// The default stretches with load; a setup timeout the job or config set
	// is an explicit budget and is never lengthened.
	budget := sysload.ScaleBudget(torchPreflightTimeout)
	if setupTimeout > 0 && setupTimeout < budget {
		return setupTimeout
	}
	return budget
}

// classifyTorchCUDAProbe only condemns placement with positive, recorded
// evidence. A missing or failed observation must not invent a driver version.
func classifyTorchCUDAProbe(probe *compat.GPUProbe, floor int, dir, command, setupPolicy string, envVars []string, devices ...string) (string, string) {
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
	meta, _ := dataloc.ScanScriptMeta(dir, command)
	projectImportable := dataloc.ProjectEnvImportable(dir, command, setupPolicy, envVars, meta)
	torchEnvs := dataloc.ScanCommandTorchEnvs(dir, command, envVars)
	minCap := ""
	if projectImportable && (len(torchEnvs.Scripts) == 0 || torchEnvs.ProjectPython) {
		minCap = placement.MinComputeCapForJob(dir)
	}
	if scriptMin := scriptTorchMinComputeCap(torchEnvs.Scripts); placement.CompareComputeCap(scriptMin, minCap) > 0 {
		minCap = scriptMin
	}
	maxCap := ""
	if projectImportable {
		maxCap = dataloc.ResolveJobTorchMaxComputeCapForPersistence(dir, command, envVars)
	} else {
		maxCap, _ = dataloc.ResolveScriptTorchMaxComputeCapForPersistence(dir, command)
	}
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

// scriptTorchMinComputeCap resolves only bounds established by the torch
// requirements in the PEP 723 environments exercised by the isolated preflight.
// If any environment leaves its release unresolved, there is no safe hard floor.
func scriptTorchMinComputeCap(envs []dataloc.ScriptTorchEnv) string {
	if len(envs) == 0 {
		return ""
	}
	minCap := ""
	for _, env := range envs {
		if env.Pin == nil {
			return ""
		}
		cap := dataloc.TorchMinComputeCap(env.Pin.Version, env.Pin.CudaVariant)
		if placement.CompareComputeCap(cap, minCap) > 0 {
			minCap = cap
		}
	}
	return minCap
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

func torchPreflightShellCommand(workingDir, jobCommand string) (string, error) {
	prefix, err := dataloc.PythonInterpreterCommandPrefix(jobCommand)
	if err != nil {
		return "", err
	}
	if prefix != "" {
		return prefix + " -c " + shellQuote(torchPreflightPythonCode), nil
	}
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
		return b.String(), nil
	}
	return `if command -v python >/dev/null 2>&1; then python -c "` + torchPreflightPythonCode + `"; elif command -v python3 >/dev/null 2>&1; then python3 -c "` + torchPreflightPythonCode + `"; else echo "weft: torch preflight: neither python nor python3 found" >&2; exit 127; fi`, nil
}

// ShouldRunTorchPreflight reports whether this command's declared environment
// requires the runner-owned CUDA probe. Admission uses this same decision so
// static scope checks do not reject commands the runtime would not probe.
func ShouldRunTorchPreflight(workingDir, jobCommand string, scriptMeta *dataloc.ScriptMeta, setupPolicy string, envVars []string) bool {
	if len(torchPreflightScriptDeps(workingDir, jobCommand)) > 0 {
		return true
	}
	redirected := dataloc.ProjectEnvImportable(workingDir, jobCommand, "none", envVars, scriptMeta)
	if scriptMeta != nil && scriptMeta.Isolated && !redirected {
		return false
	}
	// The project environment is not this command's environment. Setup already
	// declined to populate it (SetupSkipReason, decision 0023), so probing it
	// would import from an empty venv and fail by construction. A script that
	// declares torch itself is served by the script-deps branch above; one that
	// declares none — an orchestrator shelling out to an inner PEP 723 script,
	// say — has no torch to probe ahead of time and must not be blocked on it.
	importable := dataloc.ProjectEnvImportable(workingDir, jobCommand, setupPolicy, envVars, scriptMeta)
	if !redirected && dataloc.DirectUVRunPEP723Script(workingDir, jobCommand) != "" {
		return false
	}
	runtime, _ := placement.ResolveEffectiveRuntime(workingDir, jobCommand, placement.EffectiveRuntimeOptions{FloorMode: placement.RuntimeFloorFamily, JobSetupPolicy: setupPolicy, EnvVars: envVars})
	if placement.RuntimeImageOwnsTorch(runtime.Image) {
		return false
	}
	return dataloc.JobUsesTorchForEnvironment(workingDir, jobCommand, importable)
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

// prepareTorchPreflightCommand gives uv an adjacent script with the submitted
// metadata and lock. Relative sources keep their base directory, and uv retains
// ownership of indexes, interpreter selection and frozen resolution.
func prepareTorchPreflightCommand(workingDir, jobCommand string) (string, func(), error) {
	inv := dataloc.ParseUVRunScriptInvocation(jobCommand)
	if inv == nil {
		command, err := torchPreflightShellCommand(workingDir, jobCommand)
		return command, nil, err
	}
	sourcePath, metadata, err := dataloc.ReadScriptPEP723Source(workingDir, jobCommand, inv.Script)
	if err != nil {
		return "", nil, err
	}
	if metadata == nil {
		command, err := torchPreflightShellCommand(workingDir, jobCommand)
		return command, nil, err
	}
	sourcePath, err = filepath.Abs(sourcePath)
	if err != nil {
		return "", nil, fmt.Errorf("resolve preflight script: %w", err)
	}
	probe, err := os.CreateTemp(filepath.Dir(sourcePath), ".weft-torch-probe-*.py")
	if err != nil {
		return "", nil, fmt.Errorf("create script environment probe: %w", err)
	}
	probePath := probe.Name()
	cleanup := func() {
		os.Remove(probePath + ".lock")
		os.Remove(probePath)
	}
	_, writeErr := probe.Write(metadata)
	if writeErr == nil {
		_, writeErr = probe.WriteString("\n" + torchPreflightPythonCode + "\n")
	}
	closeErr := probe.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		cleanup()
		return "", nil, fmt.Errorf("write script environment probe: %w", err)
	}
	lock, err := os.ReadFile(sourcePath + ".lock")
	if err == nil {
		if err := os.WriteFile(probePath+".lock", lock, 0o600); err != nil {
			cleanup()
			return "", nil, fmt.Errorf("copy script environment lock: %w", err)
		}
	} else if !os.IsNotExist(err) {
		cleanup()
		return "", nil, fmt.Errorf("read script environment lock: %w", err)
	}
	return inv.Prefix + shellQuote(probePath), cleanup, nil
}
