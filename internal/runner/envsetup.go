package runner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/sysload"
	toml "github.com/pelletier/go-toml"
)

const direnvSetupCommand = `direnv allow && eval "$(direnv export bash)"`

var uvSystemPythonPath = "/opt/conda/bin/python"

// ResolveSetupCommand applies the job's environment-ownership declaration
// before content detection: policy "none" means the job owns its environment
// (an installed worker that never imports the target env), so detected setup
// must not run (wb129). Empty policy or "auto" detects from the working dir.
func ResolveSetupCommand(policy, workingDir string) string {
	if policy == "none" {
		return ""
	}
	return DetectSetupCommand(workingDir)
}

// DetectSetupCommand checks for environment manager marker files in the
// working directory and returns the appropriate setup command to run before
// the job command. Returns "" if no environment manager is detected.
//
// The workingDir should already have ~ expanded.
//
// Detection order (first match wins):
//  1. pyproject.toml + (uv.lock or .venv/) → uv sync
//  2. pixi.toml or pixi.lock → pixi install
//  3. environment.yml → conda env update
//  4. .envrc → direnv allow && eval "$(direnv export bash)"
func DetectSetupCommand(workingDir string) string {
	// uv: pyproject.toml + (uv.lock or .venv/)
	if fileExists(filepath.Join(workingDir, "pyproject.toml")) &&
		(fileExists(filepath.Join(workingDir, "uv.lock")) || dirExists(filepath.Join(workingDir, ".venv"))) {
		return "uv sync"
	}

	// pixi: pixi.toml or pixi.lock
	if fileExists(filepath.Join(workingDir, "pixi.toml")) || fileExists(filepath.Join(workingDir, "pixi.lock")) {
		return "pixi install"
	}

	// conda: environment.yml
	if fileExists(filepath.Join(workingDir, "environment.yml")) {
		return "conda env update"
	}

	// direnv: .envrc
	if fileExists(filepath.Join(workingDir, ".envrc")) {
		return direnvSetupCommand
	}

	return ""
}

// SetupSkipReason reports why the detected project setup is irrelevant to the
// command's runtime environment. Unknown or compound command shapes retain the
// detected setup; only proven ownership suppresses it. See decision 0023.
func SetupSkipReason(setupCmd, workingDir, command string, meta *dataloc.ScriptMeta) string {
	if setupCmd != "uv sync" {
		return ""
	}
	if meta != nil && meta.Isolated {
		return "script metadata declares isolated = true"
	}
	if script := dataloc.DirectUVRunPEP723Script(workingDir, command); script != "" {
		return fmt.Sprintf("direct uv run selects PEP 723 script environment for %s", script)
	}
	return ""
}

// WarnIfWorkdirMissingEnv writes a warning to the job's log file when no
// setup command was detected but the working directory looks like it should
// have triggered one. Without this, a wiped or partially-staged project dir
// produces a silent ModuleNotFoundError (the script imports a package that
// uv sync would have installed, but uv sync was never run because the lock
// file or pyproject.toml is missing). Logging the underlying state turns
// that into a self-explanatory failure.
//
// Cases that warrant a warning:
//   - working directory does not exist or is empty (likely wiped between jobs)
//   - pyproject.toml present but neither uv.lock nor .venv (project state
//     inconsistent — uv sync detection logic gives up silently here)
func WarnIfWorkdirMissingEnv(workingDir string, jobID int64, logPath string) {
	if workingDir == "" {
		return
	}
	info, err := os.Stat(workingDir)
	if err != nil || !info.IsDir() {
		slog.Warn("working directory missing; running command without setup",
			"component", "runner", "job_id", jobID, "workdir", workingDir, "error", err)
		appendSetupLog(logPath, []byte(fmt.Sprintf(
			"weft: working directory %q is missing; running command without env setup. Expect import errors if the job depends on a project env.\n",
			workingDir,
		)))
		return
	}
	entries, err := os.ReadDir(workingDir)
	if err == nil && len(entries) == 0 {
		slog.Warn("working directory empty; running command without setup",
			"component", "runner", "job_id", jobID, "workdir", workingDir)
		appendSetupLog(logPath, []byte(fmt.Sprintf(
			"weft: working directory %q is empty; running command without env setup. Expect import errors if the job depends on a project env.\n",
			workingDir,
		)))
		return
	}
	if fileExists(filepath.Join(workingDir, "pyproject.toml")) &&
		!fileExists(filepath.Join(workingDir, "uv.lock")) &&
		!dirExists(filepath.Join(workingDir, ".venv")) {
		slog.Warn("pyproject.toml present without uv.lock or .venv; uv sync will not run",
			"component", "runner", "job_id", jobID, "workdir", workingDir)
		appendSetupLog(logPath, []byte(
			"weft: pyproject.toml is present but neither uv.lock nor .venv exists; uv sync will not run. If this is unexpected, the project's lockfile may be missing from the working directory.\n",
		))
	}
}

// ErrSetupStalled marks a setup command killed because it stopped producing
// output, as distinct from one that ran to its wall-clock deadline. A stalled
// transfer and a genuinely slow one are different facts and warrant different
// retries.
var ErrSetupStalled = errors.New("setup command stalled")

// RunSetupCommand runs a detected environment setup command synchronously.
// If timeout > 0, the process is killed after that duration (exit code 124,
// matching the timeout(1) convention). A zero timeout uses DefaultSetupTimeout.
// The process group ID is written to the job's PGID file so the kill poller
// can reach the process during setup.
// Returns ExitInfo and error. On success, ExitInfo.ExitCode is 0 and error is nil.
func RunSetupCommand(setupCmd string, jobID int64, workingDir string, envVars []string, paths JobPaths, timeout time.Duration, command string) (ExitInfo, error) {
	return RunSetupCommandWithProgress(context.Background(), setupCmd, jobID, workingDir, envVars, paths, timeout, 0, nil, nil, command)
}

// RunSetupCommandWithStallTimeout additionally kills the command when its log
// has not grown for stallTimeout, returning ErrSetupStalled. A wall-clock
// timeout alone bounds a wedged command at the whole budget, so a hung
// download pays the maximum every time and the retry loop multiplies it; a
// stall bound charges stallTimeout instead. Pass 0 to disable.
func RunSetupCommandWithStallTimeout(setupCmd string, jobID int64, workingDir string, envVars []string, paths JobPaths, timeout, stallTimeout time.Duration, command string) (ExitInfo, error) {
	return RunSetupCommandWithProgress(context.Background(), setupCmd, jobID, workingDir, envVars, paths, timeout, stallTimeout, nil, nil, command)
}

// SetupProgressProbe reports a quantity that changes while the command makes
// progress the log does not show, such as bytes downloaded into a cache. A
// negative value means the probe could not read it; that counts as no
// change, never as progress.
type SetupProgressProbe func() int64

// RunSetupCommandWithProgress is RunSetupCommandWithStallTimeout with a
// second activity signal: the command is stalled only when neither its log
// nor progress has changed for stallTimeout. hf download writes a log line
// only when a whole file finishes, so a multi-gigabyte file downloading
// slowly is silent for longer than the stall bound while bytes arrive
// (wb188). A nil progress uses the log alone.
func RunSetupCommandWithProgress(ctx context.Context, setupCmd string, jobID int64, workingDir string, envVars []string, paths JobPaths, timeout, stallTimeout time.Duration, progress SetupProgressProbe, spendDeadline func() time.Time, command string) (ExitInfo, error) {
	return runSetupCommandContext(ctx, setupCmd, jobID, workingDir, envVars, paths, timeout, stallTimeout, progress, spendDeadline, command)
}

func runSetupCommandContext(ctx context.Context, setupCmd string, jobID int64, workingDir string, envVars []string, paths JobPaths, timeout, stallTimeout time.Duration, progress SetupProgressProbe, spendDeadline func() time.Time, command string) (ExitInfo, error) {
	if timeout == 0 {
		timeout = inventory.DefaultSetupTimeout
	}
	ctx, finishPhase := WithPhaseLimits(ctx, timeout, spendDeadline)
	defer finishPhase()
	if ctx.Err() != nil {
		return phaseExit(ctx)
	}
	preparedEnv, preparedCmd := envVars, setupCmd
	var shortcut *systemTorchMarker
	if setupCmd == "uv sync" {
		plan, prepErr := prepareUVSyncEnvironment(ctx, workingDir, setupCmd, envVars, paths.Log, command)
		if errors.Is(prepErr, ErrPhysicalStopUnknown) {
			return ExitInfo{ExitCode: 1}, prepErr
		}
		if ctx.Err() != nil {
			return phaseExit(ctx)
		}
		if prepErr != nil {
			if cleanupErr := removeSystemSitePackagesVenv(workingDir); cleanupErr != nil {
				ei := ExitInfo{ExitCode: 1}
				WriteStatusFile(paths, ei)
				return ei, fmt.Errorf("uv sync preflight failed (%v); cannot safely run full sync: %w", prepErr, cleanupErr)
			}
			slog.Warn("uv sync preflight failed; continuing with normal uv sync",
				"component", "runner", "job_id", jobID, "error", prepErr)
			appendSetupLog(paths.Log, []byte("weft: uv sync preflight failed; continuing with normal uv sync: "+prepErr.Error()+"\n"))
		} else {
			preparedCmd, preparedEnv, shortcut = plan.command, plan.env, plan.marker
			if plan.note != "" {
				appendSetupLog(paths.Log, []byte("weft: "+plan.note+"\n"))
			}
		}
	}
	if ctx.Err() != nil {
		return phaseExit(ctx)
	}
	appendSetupLog(paths.Log, []byte(fmt.Sprintf("weft: setup command: %s\n", preparedCmd)))
	slog.Debug("running setup command", "component", "runner", "job_id", jobID, "cmd", preparedCmd, "timeout", timeout)
	proc, err := StartProcess(preparedCmd, workingDir, preparedEnv, paths.Log)
	if err != nil {
		ei := ExitInfo{ExitCode: 1}
		WriteStatusFile(paths, ei)
		return ei, fmt.Errorf("setup command: %w", err)
	}
	proc.WritePIDFiles(paths)
	cancelDone := make(chan struct{})
	stopCancellation := context.AfterFunc(ctx, func() {
		defer close(cancelDone)
		stopOwnedProcess(proc)
	})
	var stalled atomic.Bool
	var stopStallWatch func()
	if stallTimeout > 0 && paths.Log != "" {
		stopStallWatch = watchSetupStall(paths.Log, stallTimeout, progress, func() {
			stalled.Store(true)
			appendSetupLog(paths.Log, []byte(fmt.Sprintf("weft: no setup output or progress for %s; treating as stalled and terminating\n", stallTimeout)))
			stopOwnedProcess(proc)
		})
	}
	waitErr := proc.Wait()
	if !stopCancellation() {
		<-cancelDone
	}
	if stopStallWatch != nil {
		stopStallWatch()
	}
	if errors.Is(waitErr, ErrPhysicalStopUnknown) {
		return ExtractExitInfo(waitErr), waitErr
	}
	if err := finishOwnedProcess(proc); err != nil {
		return ExtractExitInfo(waitErr), err
	}
	CleanupPIDFiles(paths)
	if ctx.Err() != nil {
		ei, err := phaseExit(ctx)
		WriteStatusFile(paths, ei)
		return ei, err
	}
	if stalled.Load() {
		ei := ExitInfo{ExitCode: 124}
		WriteStatusFile(paths, ei)
		return ei, fmt.Errorf("%w: no output for %s", ErrSetupStalled, stallTimeout)
	}
	if waitErr != nil {
		ei := ExtractExitInfo(waitErr)
		WriteStatusFile(paths, ei)
		return ei, fmt.Errorf("setup command failed: %w", waitErr)
	}
	if shortcut != nil {
		if err := writeSystemTorchMarker(workingDir, *shortcut); err != nil {
			slog.Warn("could not record system-torch shortcut", "component", "runner", "job_id", jobID, "error", err)
			appendSetupLog(paths.Log, []byte("weft: could not record the system-torch shortcut ("+err.Error()+"); the workload keeps uv's run synchronization\n"))
		}
	}
	return ExitInfo{}, nil
}

// uvSyncPlan is the prepared project `uv sync` setup.
type uvSyncPlan struct {
	command string
	env     []string
	// note explains a declined system-torch shortcut for the job log.
	note string
	// marker is non-nil when the plan applies the system-torch shortcut.
	// Setup records it after the sync succeeds.
	marker *systemTorchMarker
}

// prepareUVSyncEnvironment plans the project `uv sync`. It first discards
// any shortcut record left by an earlier setup, so the workload can only rely
// on a shortcut this setup applied. When decideSystemTorch accepts the
// shortcut, .venv is brought onto the image interpreter and the plan applies
// only if that .venv imports exactly the image distributions it verified;
// otherwise the plan is the submitted command and environment. logPath
// receives the shortcut and venv-rebuild notices.
func prepareUVSyncEnvironment(ctx context.Context, workingDir, setupCmd string, envVars []string, logPath, command string) (uvSyncPlan, error) {
	plan := uvSyncPlan{command: setupCmd, env: envVars}
	if ctx.Err() != nil {
		return plan, context.Cause(ctx)
	}
	if err := clearSystemTorchMarker(workingDir); err != nil {
		return plan, err
	}
	decision, err := decideSystemTorch(ctx, workingDir, command, envVars)
	if err != nil {
		return plan, err
	}
	if ctx.Err() != nil {
		return plan, context.Cause(ctx)
	}
	if !decision.candidate {
		if err := removeSystemSitePackagesVenv(workingDir); err != nil {
			return plan, err
		}
		plan.note = decision.reason
		return plan, nil
	}
	project, err := projectEnvironmentDigest(workingDir)
	if err != nil {
		return plan, err
	}
	if err := ensureSystemSitePackagesVenv(ctx, workingDir, decision.venvHome, logPath); err != nil {
		return plan, err
	}
	mismatch, mismatchErr := effectiveImageMismatch(ctx, workingDir, envVars, decision.image)
	if mismatchErr != nil {
		return plan, mismatchErr
	}
	if mismatch != "" {
		if err := removeSystemSitePackagesVenv(workingDir); err != nil {
			return plan, err
		}
		plan.note = declinedSystemTorchReason(mismatch)
		return plan, nil
	}
	decision.eligibility.EffectiveEnvironmentMatches = true
	if !dataloc.SystemTorchShortcutEligible(command, decision.eligibility) {
		if err := removeSystemSitePackagesVenv(workingDir); err != nil {
			return plan, err
		}
		plan.note = declinedSystemTorchReason("runtime conformance evidence is incomplete")
		return plan, nil
	}
	packages := slices.Sorted(maps.Keys(decision.image))
	appendSetupLog(logPath, []byte("weft: system-torch shortcut: "+decision.evidence+"; UV_PYTHON="+uvSystemPythonPath+", skipping image-provided packages "+strings.Join(packages, ", ")+"\n"))
	plan.command = setupCmd + dataloc.UVNoInstallPackageFlags(packages)
	plan.env = mergeEnvVars(envVars, []string{"UV_PYTHON=" + uvSystemPythonPath})
	plan.marker = &systemTorchMarker{
		Python:   uvSystemPythonPath,
		VenvHome: decision.venvHome,
		Project:  project,
		Command:  command,
		Image:    decision.image,
	}
	return plan, nil
}

// uvRunEnvAdditions returns env vars that suppress uv's implicit sync on every
// `uv run` invocation reachable from the job. It returns UV_NO_SYNC only when
// this setup recorded an applied system-torch shortcut for the same image
// interpreter, project files, and command; no explicit UV_PYTHON or other
// UV_PROJECT_ENVIRONMENT selects another interpreter or environment; .venv is
// still the system-site-packages environment
// setup prepared; and .venv still imports exactly the image distributions
// setup omitted. The implicit sync would otherwise install the packages setup
// skipped. A declined shortcut or a setup that fell back to a normal
// `uv sync` leaves no record, so uv's locked synchronization stays in place.
// note explains a withheld UV_NO_SYNC when a record existed.
//
// UV_NO_SYNC is set in the process env rather than as a `--no-sync` command
// flag so it covers compound shell commands, loop bodies, justfile recipes,
// and nested scripts — anywhere uv may be invoked, not just the top-level
// command string.
func uvRunEnvAdditions(ctx context.Context, workingDir, setupCmd string, envVars []string, command string) (additions []string, note string, err error) {
	if setupCmd != "uv sync" {
		return nil, "", nil
	}
	marker, err := readSystemTorchMarker(workingDir)
	if err != nil || marker == nil {
		return nil, "", err
	}
	reason, err := marker.withheldReason(ctx, workingDir, envVars, command)
	if err != nil {
		return nil, "", err
	}
	if reason != "" {
		return nil, "UV_NO_SYNC withheld: " + reason + "; uv run keeps its locked synchronization", nil
	}
	return []string{"UV_NO_SYNC=1"}, "", nil
}

// applyUVRunEnvAdditions calls uvRunEnvAdditions and merges the result into
// envVars. Ordinary shortcut probe failures retain the original environment;
// cancellation and unverified physical stop prevent command admission.
func applyUVRunEnvAdditions(ctx context.Context, workingDir, setupCmd string, envVars []string, jobID int64, logPath, command string) ([]string, error) {
	uvEnv, note, err := uvRunEnvAdditions(ctx, workingDir, setupCmd, envVars, command)
	if errors.Is(err, ErrPhysicalStopUnknown) {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if err != nil {
		slog.Warn("uv run env-vars preflight failed; continuing without UV_NO_SYNC",
			"component", "runner", "job_id", jobID, "error", err)
		appendSetupLog(logPath, []byte("weft: uv run env-vars preflight failed; continuing without UV_NO_SYNC: "+err.Error()+"\n"))
		return envVars, nil
	}
	if note != "" {
		appendSetupLog(logPath, []byte("weft: "+note+"\n"))
	}
	if len(uvEnv) == 0 {
		return envVars, nil
	}
	appendSetupLog(logPath, []byte("weft: UV_NO_SYNC=1 set; uv run will skip implicit sync\n"))
	return mergeEnvVars(envVars, uvEnv), nil
}

// systemTorchMarkerName is the record, inside .venv, of a completed
// system-torch shortcut setup. Rebuilding or replacing .venv removes it.
const systemTorchMarkerName = "weft-system-torch.json"

// systemTorchMarker binds an applied shortcut to the evidence setup used.
type systemTorchMarker struct {
	Python   string `json:"python"`
	VenvHome string `json:"venv_home"`
	// Project digests the files that determine the locked environment.
	Project string `json:"project_sha256"`
	Command string `json:"command"`
	// Image maps each package setup omitted to the image distribution it
	// verified against uv.lock.
	Image map[string]pythonDistribution `json:"image"`
}

func systemTorchMarkerPath(workingDir string) string {
	return filepath.Join(workingDir, ".venv", systemTorchMarkerName)
}

// markerAbsent reports whether err means no record exists, including when
// .venv itself is missing or not a directory.
func markerAbsent(err error) bool {
	return os.IsNotExist(err) || errors.Is(err, syscall.ENOTDIR)
}

func clearSystemTorchMarker(workingDir string) error {
	if err := os.Remove(systemTorchMarkerPath(workingDir)); err != nil && !markerAbsent(err) {
		return fmt.Errorf("remove system-torch shortcut record: %w", err)
	}
	return nil
}

func writeSystemTorchMarker(workingDir string, marker systemTorchMarker) error {
	data, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	return os.WriteFile(systemTorchMarkerPath(workingDir), data, 0o644)
}

// readSystemTorchMarker returns nil without error when setup recorded no
// applied shortcut.
func readSystemTorchMarker(workingDir string) (*systemTorchMarker, error) {
	data, err := os.ReadFile(systemTorchMarkerPath(workingDir))
	if err != nil {
		if markerAbsent(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read system-torch shortcut record: %w", err)
	}
	var marker systemTorchMarker
	if err := json.Unmarshal(data, &marker); err != nil {
		return nil, fmt.Errorf("parse system-torch shortcut record: %w", err)
	}
	if len(marker.Image) == 0 {
		return nil, errors.New("system-torch shortcut record lists no image packages")
	}
	return &marker, nil
}

// withheldReason returns why the workload must not rely on the recorded
// shortcut, or "" when it may.
func (m *systemTorchMarker) withheldReason(ctx context.Context, workingDir string, envVars []string, command string) (string, error) {
	if m.Python != uvSystemPythonPath {
		return "the image interpreter differs from the one setup used", nil
	}
	if explicit := explicitUVPython(envVars); explicit != "" {
		return "explicit UV_PYTHON=" + explicit, nil
	}
	if env := uvProjectEnvironmentDir(workingDir, envVars); env != filepath.Join(workingDir, ".venv") {
		return "UV_PROJECT_ENVIRONMENT selects " + env, nil
	}
	if m.Command != command {
		return "the workload command differs from the setup command", nil
	}
	project, err := projectEnvironmentDigest(workingDir)
	if err != nil {
		return "", err
	}
	if project != m.Project {
		return "uv.lock, pyproject.toml, or .python-version changed after setup", nil
	}
	if !venvMatchesSystemContract(filepath.Join(workingDir, ".venv"), uvSystemPythonPath, m.VenvHome) {
		return ".venv is no longer the system-site-packages environment setup prepared", nil
	}
	return effectiveImageMismatch(ctx, workingDir, envVars, m.Image)
}

// projectEnvironmentDigest digests the files that determine the project's
// locked environment and interpreter request.
func projectEnvironmentDigest(workingDir string) (string, error) {
	h := sha256.New()
	for _, name := range []string{"uv.lock", "pyproject.toml", ".python-version"} {
		data, err := os.ReadFile(filepath.Join(workingDir, name))
		switch {
		case os.IsNotExist(err):
			fmt.Fprintf(h, "%s absent\x00", name)
			continue
		case err != nil:
			return "", fmt.Errorf("read %s: %w", name, err)
		}
		fmt.Fprintf(h, "%s %d\x00", name, len(data))
		h.Write(data)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// systemTorchDecision records the runtime preflight candidate. The shared
// eligibility gate runs only after the effective environment has been checked;
// the workload relies only on the record of a setup that applied the shortcut.
type systemTorchDecision struct {
	candidate bool
	// reason explains a declined candidate; it is empty when the project was
	// never a candidate.
	reason string
	// evidence records the observed conformance of an accepted shortcut.
	evidence string
	// venvHome is the pyvenv.cfg home that a .venv created by the image
	// interpreter records.
	venvHome string
	// image maps each package the shortcut omits from installation to the
	// image distribution verified against uv.lock.
	image       map[string]pythonDistribution
	eligibility dataloc.TorchShortcutEvidence
}

func declinedSystemTorchReason(reason string) string {
	return "system-torch shortcut declined: " + reason + "; running full uv sync"
}

func declineSystemTorch(reason string) (systemTorchDecision, error) {
	return systemTorchDecision{reason: declinedSystemTorchReason(reason)}, nil
}

// decideSystemTorch decides whether the image interpreter and its installed
// packages can stand in for the project's locked ones. envVars are the job's
// environment additions; an explicit UV_PYTHON there or in the process
// environment keeps the user's interpreter selection, and a
// UV_PROJECT_ENVIRONMENT other than .venv keeps the user's environment.
//
// Acceptance requires positive evidence at every step: a probed system
// interpreter that satisfies the project's interpreter requests; a uv.lock
// that resolves torch and every other image-provided package it lists
// exactly once from a supported canonical registry
// (dataloc.ReadImageTorchLock); for each of those packages an image
// distribution whose code and native-library trees load from its own
// location (distributionProbeScript), that is the locked release and build;
// and uv's offline confirmation that the lock is current
// for the project. Missing, ambiguous, or failed evidence declines the
// shortcut, so setup runs normal locked synchronization.
func decideSystemTorch(ctx context.Context, workingDir, command string, envVars []string) (systemTorchDecision, error) {
	if setupPythonPath := strings.TrimSpace(uvSystemPythonPath); setupPythonPath == "" {
		return systemTorchDecision{}, nil
	}
	if _, err := os.Stat(uvSystemPythonPath); err != nil {
		if os.IsNotExist(err) {
			return systemTorchDecision{}, nil
		}
		return systemTorchDecision{}, fmt.Errorf("stat %s: %w", uvSystemPythonPath, err)
	}
	torchProject, err := pyprojectDependsOnTorch(filepath.Join(workingDir, "pyproject.toml"))
	if err != nil {
		return systemTorchDecision{}, err
	}
	if !torchProject {
		return systemTorchDecision{}, nil
	}
	if strings.TrimSpace(command) == "" {
		return declineSystemTorch("job command evidence is unavailable")
	}
	if dataloc.UVCommandMayClearNoSync(command) {
		return declineSystemTorch("command may override UV_NO_SYNC")
	}
	// Keep user-selected interpreters and project environments.
	if explicit := explicitUVPython(envVars); explicit != "" {
		return declineSystemTorch("explicit UV_PYTHON=" + explicit)
	}
	if env := uvProjectEnvironmentDir(workingDir, envVars); env != filepath.Join(workingDir, ".venv") {
		return declineSystemTorch("UV_PROJECT_ENVIRONMENT selects " + env)
	}
	// Only use probed runtime evidence.
	sys, venvHome, _, sysErr := systemPythonProbe(ctx)
	if sysErr != nil {
		if ctx.Err() != nil || errors.Is(sysErr, ErrPhysicalStopUnknown) {
			return systemTorchDecision{}, sysErr
		}
		return declineSystemTorch("system Python version could not be verified")
	}
	if req := pythonVersionRequest(workingDir); req != "" {
		matches, probeErr := systemPythonSatisfies(ctx, req)
		if probeErr != nil {
			return systemTorchDecision{}, probeErr
		}
		if !matches {
			return declineSystemTorch(fmt.Sprintf(".python-version=%s could not be verified for system Python %s", req, sys))
		}
	}
	constraints, err := projectRequiresPython(workingDir)
	if err != nil {
		return systemTorchDecision{}, err
	}
	if req := dataloc.ScanScriptRequiresPython(workingDir, command); req != "" {
		constraints = append(constraints, req)
	}
	if len(constraints) > 0 {
		matches, probeErr := systemPythonSatisfies(ctx, strings.Join(constraints, ","))
		if probeErr != nil {
			return systemTorchDecision{}, probeErr
		}
		if !matches {
			return declineSystemTorch(fmt.Sprintf("system Python does not satisfy requires-python %q", strings.Join(constraints, ",")))
		}
	}
	lock, err := dataloc.ReadImageTorchLock(filepath.Join(workingDir, "uv.lock"))
	if err != nil {
		return declineSystemTorch(fmt.Sprintf("uv.lock does not establish one resolved runtime (%v)", err))
	}
	names := slices.Sorted(maps.Keys(lock.Packages))
	image, err := probePythonDistributions(ctx, uvSystemPythonPath, "", nil, true, names)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, ErrPhysicalStopUnknown) {
			return systemTorchDecision{}, err
		}
		return declineSystemTorch(fmt.Sprintf("image packages could not be observed (%v)", err))
	}
	matched := make([]string, 0, len(names))
	for _, name := range names {
		locked := lock.Packages[name]
		want := describeLockedPackage(locked, lock.CUDAVariant)
		installed, ok := image[name]
		switch {
		case !ok:
			return declineSystemTorch(fmt.Sprintf("image provides no %s for locked %s %s", name, name, want))
		case !installed.importsFromDistribution():
			return declineSystemTorch(fmt.Sprintf("image %s %s is not imported from its own distribution", name, installed.Version))
		case !lockedPackageMatches(installed.Version, locked, lock.CUDAVariant):
			return declineSystemTorch(fmt.Sprintf("image %s %s does not match locked %s %s", name, installed.Version, name, want))
		}
		matched = append(matched, name+" "+installed.Version)
	}
	if err := uvLockIsCurrent(ctx, workingDir, envVars); err != nil {
		if ctx.Err() != nil || errors.Is(err, ErrPhysicalStopUnknown) {
			return systemTorchDecision{}, err
		}
		return declineSystemTorch(fmt.Sprintf("uv.lock could not be confirmed current for the project (%v)", err))
	}
	return systemTorchDecision{
		candidate: true,
		evidence:  "image " + strings.Join(matched, ", ") + " match uv.lock",
		venvHome:  venvHome,
		image:     image,
		eligibility: dataloc.TorchShortcutEvidence{
			PythonCompatible:            true,
			InterpreterSelectionMatches: true,
			LockCurrentAndCanonical:     true,
			ImagePackagesMatchLock:      true,
		},
	}, nil
}

func describeLockedPackage(locked dataloc.LockedImagePackage, cudaVariant string) string {
	if !locked.TorchBuild || cudaVariant == "" || strings.Contains(locked.Version, "+") {
		return locked.Version
	}
	return locked.Version + " (" + cudaVariant + ")"
}

// lockedPackageMatches reports whether an installed image distribution
// version is the distribution uv.lock resolves. Public versions must be
// identical. A locked local build label ("2.7.0+cu128") requires that same
// label. A torch-family PyPI version ("2.7.0") requires the image label to
// name the lock's CUDA variant; without that variant or an image label the
// build is unknown and does not match. Any other package must carry the
// locked version exactly.
func lockedPackageMatches(installed string, locked dataloc.LockedImagePackage, cudaVariant string) bool {
	installedPublic, installedLocal, _ := strings.Cut(normalizeTorchVersion(installed), "+")
	lockedPublic, lockedLocal, _ := strings.Cut(normalizeTorchVersion(locked.Version), "+")
	if installedPublic == "" || installedPublic != lockedPublic {
		return false
	}
	if lockedLocal != "" || !locked.TorchBuild {
		return installedLocal == lockedLocal
	}
	variant := strings.ToLower(strings.TrimSpace(cudaVariant))
	return variant != "" && installedLocal == variant
}

// uvLockCheckTimeout bounds the offline lock validation. An up-to-date lock
// validates without resolution; one that needs resolution fails offline.
const uvLockCheckTimeout = 30 * time.Second

// uvLockIsCurrent asks uv, offline and without writing, whether uv.lock is
// current for the project under the interpreter the shortcut would select.
// A stale lock would be re-resolved by `uv sync`, so the parsed lock would
// not be the runtime.
func uvLockIsCurrent(ctx context.Context, workingDir string, envVars []string) error {
	uv, err := exec.LookPath("uv")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, sysload.ScaleBudget(uvLockCheckTimeout))
	defer cancel()
	cmd := exec.Command(uv, "lock", "--locked", "--offline")
	cmd.Dir = workingDir
	cmd.Env = mergeEnvVars(mergeEnvVars(os.Environ(), envVars), []string{
		"UV_PYTHON=" + uvSystemPythonPath,
		"UV_PYTHON_DOWNLOADS=never",
	})
	out, err := runOwnedOutput(ctx, cmd, true)
	if err != nil {
		if errors.Is(err, ErrPhysicalStopUnknown) {
			return err
		}
		if ctx.Err() != nil {
			return fmt.Errorf("uv lock --locked: %w", context.Cause(ctx))
		}
		if detail := lastLine(out); detail != "" {
			return fmt.Errorf("%w: %s", err, detail)
		}
		return err
	}
	return nil
}

// explicitUVPython returns a non-empty UV_PYTHON selected by the job's
// environment additions or inherited by the process.
func explicitUVPython(envVars []string) string {
	for _, entry := range envVars {
		key, value, ok := strings.Cut(entry, "=")
		if ok && key == "UV_PYTHON" && strings.TrimSpace(value) != "" {
			return value
		}
	}
	return strings.TrimSpace(os.Getenv("UV_PYTHON"))
}

// normalizeTorchVersion lowercases a version and applies PEP 440's local
// segment separator normalization, so "+CU128" equals "+cu128" and
// "+cpu_cxx11" equals "+cpu.cxx11".
func normalizeTorchVersion(v string) string {
	v = strings.ToLower(strings.TrimSpace(v))
	public, local, ok := strings.Cut(v, "+")
	if !ok {
		return public
	}
	return public + "+" + strings.NewReplacer("-", ".", "_", ".").Replace(local)
}

// pythonDistribution is an installed distribution as one interpreter, in one
// environment, would import it.
type pythonDistribution struct {
	Version string `json:"version"`
	// Location is the resolved sys.path entry holding the distribution's
	// metadata.
	Location string `json:"location"`
	// Module is the resolved directory the distribution's code is loaded
	// from: for torch-family packages and triton, the sys.path entry their
	// import package loads from; for every other distribution (the NVIDIA
	// runtime libraries), Location when each import and native-library tree
	// its RECORD installs resolves only there, otherwise the first
	// conflicting tree. "" means the location could not be established. A
	// missing Module is never evidence of conformance.
	Module *string `json:"module,omitempty"`
}

// importsFromDistribution reports whether importing the package loads the
// code installed with this distribution's metadata.
func (d pythonDistribution) importsFromDistribution() bool {
	return d.Location != "" && d.Module != nil && *d.Module == d.Location
}

func (d pythonDistribution) importLocation() string {
	if d.Module != nil && *d.Module != "" {
		return *d.Module
	}
	return d.Location
}

// distributionProbeScript prints, as one JSON line, each named distribution
// the interpreter finds first on sys.path: its metadata version and location,
// and the directory its code loads from ("module"). It reads metadata and
// locates top-level module specs without importing or executing any package.
//
// Torch-family packages and triton have known import names; module is the
// sys.path entry their spec loads from. Any other distribution — the NVIDIA
// runtime libraries, which share the nvidia namespace and are found both by
// import and by torch scanning every sys.path entry for nvidia/<lib>/lib —
// is resolved from its RECORD by tree_owner:
//   - Every installed file RECORD lists under the location must exist at its
//     real path, so a missing, symlinked or escaping file leaves ownership
//     unknown.
//   - Each top-level package the RECORD installs must resolve, as a spec, to
//     the location's directory: the regular package there, or a namespace
//     whose portions are all real directories and include it. A top-level
//     module must load from the location.
//   - No namespace portion or sys.path entry searched before the location's
//     directory may hold a directory of that package containing any child
//     the distribution installs (nvidia/cuda_runtime as a directory or
//     module): import takes the first portion holding the child, and torch
//     loads the first nvidia/<lib>/lib it finds on sys.path, even when the
//     image's nvidia is a regular package. A tree searched after the
//     location's is itself shadowed. Unrelated children of a shared
//     namespace (another vendor's nvidia/dali) do not conflict.
//
// module is the location when all of these hold, the first conflicting tree
// when one shadows it, and "" when the RECORD or a spec cannot establish it.
const distributionProbeScript = `import importlib.machinery as machinery, importlib.metadata as metadata, importlib.util as util, json, os, sys
modules = {"torch": "torch", "torchvision": "torchvision", "torchaudio": "torchaudio", "triton": "triton", "pytorch-triton": "triton"}
suffixes = sorted(machinery.all_suffixes(), key=len, reverse=True)
def import_name(entry):
    for suffix in suffixes:
        if len(entry) > len(suffix) and entry.endswith(suffix):
            return entry[:-len(suffix)]
    return entry
def find(name):
    try:
        return util.find_spec(name)
    except (ImportError, ValueError):
        return None
def loaded_dir(spec):
    if spec is None or spec.origin is None or not spec.has_location:
        return None
    return os.path.dirname(os.path.realpath(spec.origin))
def tree_owner(dist, location):
    if dist.read_text("RECORD") is None:
        return ""
    packages, top_modules = {}, set()
    for f in dist.files or ():
        parts = f.parts
        if not parts or f.is_absolute() or ".." in parts or "__pycache__" in parts or f.suffix == ".pyc" or parts[0].endswith((".dist-info", ".data")):
            continue
        path = os.path.join(location, *parts)
        if os.path.realpath(path) != os.path.normpath(path) or not os.path.isfile(path):
            return ""
        if len(parts) == 1:
            top_modules.add(import_name(parts[0]))
        else:
            packages.setdefault(parts[0], set()).add(import_name(parts[1]))
    if not packages and not top_modules:
        return ""
    for name in sorted(top_modules):
        loaded = loaded_dir(find(name))
        if loaded != location:
            return loaded or ""
    for top, children in sorted(packages.items()):
        tree = os.path.join(location, top)
        spec = find(top)
        if spec is None or spec.submodule_search_locations is None:
            return loaded_dir(spec) or ""
        portions = list(spec.submodule_search_locations)
        loaded = loaded_dir(spec)
        if loaded is not None:
            if loaded != tree:
                return loaded
        elif tree not in [os.path.realpath(p) for p in portions] or not all(os.path.isdir(p) for p in portions):
            return ""
        children.discard("__init__")
        for candidates in (portions, [os.path.join(entry, top) for entry in sys.path]):
            for other in candidates:
                if not os.path.isdir(other):
                    continue
                real = os.path.realpath(other)
                if real == tree:
                    break
                try:
                    names = {import_name(n) for n in os.listdir(real)}
                except OSError:
                    return real
                if names & children:
                    return real
    return location
found = {}
for name in sys.argv[1:]:
    try:
        dist = metadata.distribution(name)
    except metadata.PackageNotFoundError:
        continue
    location = os.path.realpath(str(dist.locate_file("")))
    entry = {"version": dist.version, "location": location}
    if name in modules:
        spec = util.find_spec(modules[name])
        origin = spec.origin if spec is not None and spec.origin else ""
        entry["module"] = os.path.realpath(os.path.dirname(os.path.dirname(origin))) if origin else ""
    else:
        entry["module"] = tree_owner(dist, location)
    found[name] = entry
print(json.dumps(found))`

// probePythonDistributions runs distributionProbeScript for names with
// python. isolated adds -I, which observes the interpreter's own
// site-packages without the environment, user site, or working directory.
// Otherwise the probe runs in dir with env (nil inherits the process
// environment), the way a workload interpreter starts.
func probePythonDistributions(ctx context.Context, python, dir string, env []string, isolated bool, names []string) (map[string]pythonDistribution, error) {
	args := make([]string, 0, len(names)+3)
	if isolated {
		args = append(args, "-I")
	}
	args = append(args, "-c", distributionProbeScript)
	args = append(args, names...)
	ctx, cancel := context.WithTimeout(ctx, sysload.ScaleBudget(systemPythonProbeTimeout))
	defer cancel()
	cmd := exec.Command(python, args...)
	cmd.Dir = dir
	cmd.Env = env
	out, runErr := runOwnedOutput(ctx, cmd, false)
	if runErr != nil {
		if errors.Is(runErr, ErrPhysicalStopUnknown) {
			return nil, runErr
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("probe %s: %w", python, context.Cause(ctx))
		}
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			if detail := lastLine(exitErr.Stderr); detail != "" {
				return nil, fmt.Errorf("probe %s: %w: %s", python, runErr, detail)
			}
		}
		return nil, fmt.Errorf("probe %s: %w", python, runErr)
	}
	found := map[string]pythonDistribution{}
	if err := json.Unmarshal([]byte(lastLine(out)), &found); err != nil {
		return nil, fmt.Errorf("probe %s: %w", python, err)
	}
	return found, nil
}

// effectiveImageMismatch reports how the project .venv, started the way the
// workload starts it (job environment, working directory), fails to import
// exactly the image distributions in image; "" when it imports them all. A
// distribution in .venv, a user site, or PYTHONPATH that shadows an image
// distribution is a mismatch; so is a code or native-library tree there
// without distribution metadata (an nvidia/cuda_runtime directory) that
// import or torch's sys.path library search would load instead, and so is a
// failed observation. The image probe in decideSystemTorch applies the same
// distributionProbeScript checks to the isolated image interpreter.
func effectiveImageMismatch(ctx context.Context, workingDir string, envVars []string, image map[string]pythonDistribution) (string, error) {
	names := slices.Sorted(maps.Keys(image))
	python := filepath.Join(workingDir, ".venv", "bin", "python")
	effective, err := probePythonDistributions(ctx, python, workingDir, mergeEnvVars(os.Environ(), envVars), false, names)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, ErrPhysicalStopUnknown) {
			return "", err
		}
		return fmt.Sprintf(".venv packages could not be observed (%v)", err), nil
	}
	for _, name := range names {
		want := image[name]
		got, ok := effective[name]
		if !ok {
			return fmt.Sprintf(".venv does not import the image's %s %s", name, want.Version), nil
		}
		if got.Version != want.Version || got.Location != want.Location || !got.importsFromDistribution() {
			return fmt.Sprintf(".venv imports %s %s from %s, not the image's %s from %s", name, got.Version, got.importLocation(), want.Version, want.Location), nil
		}
	}
	return "", nil
}

func lastLine(data []byte) string {
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	return strings.TrimSpace(lines[len(lines)-1])
}

func projectRequiresPython(dir string) ([]string, error) {
	data, err := os.ReadFile(filepath.Join(dir, "pyproject.toml"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read pyproject: %w", err)
	}
	var document struct {
		Project struct {
			RequiresPython string `toml:"requires-python"`
		} `toml:"project"`
	}
	if err := toml.Unmarshal(data, &document); err != nil {
		return nil, fmt.Errorf("parse pyproject: %w", err)
	}
	if document.Project.RequiresPython == "" {
		return nil, nil
	}
	return []string{document.Project.RequiresPython}, nil
}

// systemPythonSatisfies delegates PEP 440 parsing and intersection to uv,
// without allowing managed interpreters or downloads. The resolved executable
// must be the proposed system interpreter itself.
func systemPythonSatisfies(ctx context.Context, spec string) (bool, error) {
	uv, err := exec.LookPath("uv")
	if err != nil || strings.TrimSpace(spec) == "" {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, sysload.ScaleBudget(systemPythonProbeTimeout))
	defer cancel()
	cmd := exec.Command(uv, "python", "find", "--no-project", "--system", "--offline", spec)
	cmd.Env = mergeEnvVars(os.Environ(), []string{
		"UV_PYTHON_PREFERENCE=only-system",
		"UV_PYTHON_DOWNLOADS=never",
	})
	out, err := runOwnedOutput(ctx, cmd, false)
	if err != nil {
		if errors.Is(err, ErrPhysicalStopUnknown) {
			return false, err
		}
		if ctx.Err() != nil {
			return false, context.Cause(ctx)
		}
		return false, nil
	}
	resolved, err := filepath.EvalSymlinks(strings.TrimSpace(string(out)))
	if err != nil {
		return false, err
	}
	system, err := filepath.EvalSymlinks(uvSystemPythonPath)
	return err == nil && resolved == system, err
}

func pyprojectDependsOnTorch(path string) (bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("read pyproject: %w", err)
	}
	lower := strings.ToLower(string(data))
	return strings.Contains(lower, "\"torch") || strings.Contains(lower, "'torch"), nil
}

// pyVersionLineRE accepts only complete stable version selectors. Unrecognized
// pins are treated as unverified and cause the optional shortcut to decline.
var pyVersionLineRE = regexp.MustCompile(`^(\d+\.\d+(?:\.\d+)?)$`)

func isAlphaUnderscore(s string) bool {
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_') {
			return false
		}
	}
	return true
}

// pythonVersionRequest reads .python-version and returns an exact stable
// version selector, or an unverified marker for an unsupported non-empty pin.
//
// Implementation prefixes are preserved so uv validates the requested
// implementation and version against the canonical system interpreter.
func pythonVersionRequest(workingDir string) string {
	data, err := os.ReadFile(filepath.Join(workingDir, ".python-version"))
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		impl := ""
		if idx := strings.Index(line, "@"); idx >= 0 {
			impl = strings.ToLower(line[:idx])
			line = line[idx+1:]
		} else if i := strings.Index(line, "-"); i > 0 {
			// "cpython-3.13" / "pypy-3.10" form: prefix before the first
			// dash is the implementation only when it's a pure
			// letters/underscore identifier. Otherwise dotted version
			// forms like "3.13-rc1" or "3.13.5-foo" would be misread as
			// impl="3.13", suppressing the decline-on-mismatch path.
			prefix := line[:i]
			if prefix != "" && isAlphaUnderscore(prefix) {
				impl = strings.ToLower(prefix)
				line = line[i+1:]
			}
		}
		m := pyVersionLineRE.FindStringSubmatch(line)
		if m == nil {
			return "unverified"
		}
		ver := m[1]
		if impl != "" && impl != "cpython" {
			return impl + ":" + ver
		}
		return ver
	}
	return ""
}

// The probe runs before RunSetupCommand's setup_timeout watchdog arms,
// so it needs its own deadline to keep a hung interpreter from wedging
// setup. The idle-machine bound stretches with load at each use.
const systemPythonProbeTimeout = 10 * time.Second

// -I runs Python in isolated mode (suppresses PYTHONSTARTUP, sitecustomize,
// and usercustomize) so probe output isn't preceded by banners.
const systemPythonProbeScript = `import sys, os, glob, re
print('%d.%d' % (sys.version_info[0], sys.version_info[1]))
print(os.path.dirname(getattr(sys, '_base_executable', sys.executable)))
versions=[]
for path in glob.glob('/opt/conda/lib/python*/site-packages/torch-*.dist-info/METADATA'):
    text=open(path, encoding='utf-8').read(4096)
    match=re.search(r'(?m)^Version:\s*(\S+)', text)
    if match: versions.append(match.group(1))
print(versions[0] if len(versions)==1 else 'unknown')`

// systemPythonProbe returns the interpreter's runtime major.minor and the
// directory `python -m venv` would record as `home` in pyvenv.cfg. The
// home value follows symlinks the way Python's venv module does, so
// callers can compare it against an existing pyvenv.cfg's home without a
// separate filepath.EvalSymlinks dance.
func systemPythonProbe(ctx context.Context) (version, venvHome, torchVersion string, err error) {
	ctx, cancel := context.WithTimeout(ctx, sysload.ScaleBudget(systemPythonProbeTimeout))
	defer cancel()
	out, runErr := runOwnedOutput(ctx, exec.Command(uvSystemPythonPath, "-I", "-c", systemPythonProbeScript), false)
	if runErr != nil {
		if errors.Is(runErr, ErrPhysicalStopUnknown) {
			return "", "", "", runErr
		}
		if ctx.Err() != nil {
			return "", "", "", fmt.Errorf("probe %s: %w", uvSystemPythonPath, context.Cause(ctx))
		}
		return "", "", "", fmt.Errorf("probe %s: %w", uvSystemPythonPath, runErr)
	}
	lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	if len(lines) < 3 {
		return "", "", "", fmt.Errorf("probe %s: expected 3 lines, got %q", uvSystemPythonPath, string(out))
	}
	version = strings.TrimSpace(lines[len(lines)-3])
	venvHome = strings.TrimSpace(lines[len(lines)-2])
	torchVersion = strings.TrimSpace(lines[len(lines)-1])
	return version, venvHome, torchVersion, nil
}

func systemTorchVersionsMatch(lockVersion, imageVersion string) bool {
	return lockVersion != "" && imageVersion != "" && imageVersion != "unknown" && lockVersion == imageVersion
}

// venvMatchesSystemContract reports whether the venv at venvDir was built
// with --system-site-packages against expectedPython.
//
// `home` in pyvenv.cfg is accepted as either filepath.Dir(expectedPython)
// or any value in additionalAcceptedHomes — pass the value returned by
// systemPythonProbe to accept symlink-resolved paths the way Python's
// venv module writes them.
func venvMatchesSystemContract(venvDir, expectedPython string, additionalAcceptedHomes ...string) bool {
	cfg, err := os.ReadFile(filepath.Join(venvDir, "pyvenv.cfg"))
	if err != nil {
		return false
	}
	acceptableHomes := append([]string{filepath.Dir(expectedPython)}, additionalAcceptedHomes...)
	hasSystemSitePackages := false
	homeMatches := false
	for _, line := range strings.Split(string(cfg), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "include-system-site-packages":
			if strings.EqualFold(strings.TrimSpace(value), "true") {
				hasSystemSitePackages = true
			}
		case "home":
			got := strings.TrimSpace(value)
			for _, accepted := range acceptableHomes {
				if got != "" && got == accepted {
					homeMatches = true
					break
				}
			}
		}
	}
	return hasSystemSitePackages && homeMatches
}

// removeSystemSitePackagesVenv prevents a declined shortcut from reusing an
// environment that can still import packages from the image.
func removeSystemSitePackagesVenv(workingDir string) error {
	cfg, err := os.ReadFile(filepath.Join(workingDir, ".venv", "pyvenv.cfg"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, line := range strings.Split(string(cfg), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if ok && strings.TrimSpace(key) == "include-system-site-packages" && strings.EqualFold(strings.TrimSpace(value), "true") {
			if err := os.RemoveAll(filepath.Join(workingDir, ".venv")); err != nil {
				return fmt.Errorf("remove system-site-packages .venv for full sync: %w", err)
			}
			return nil
		}
	}
	return nil
}

// ensureSystemSitePackagesVenv brings .venv into compliance with the
// system-torch contract: system site packages and a home of
// uvSystemPythonPath's directory or venvHome, the probed home its venv
// module records. Wipes and rebuilds when the existing venv doesn't match.
// When logPath is non-empty, the rebuild is announced there so users grepping
// the job log can see why .venv contents were discarded.
func ensureSystemSitePackagesVenv(ctx context.Context, workingDir, venvHome, logPath string) error {
	venvDir := filepath.Join(workingDir, ".venv")
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	// Probe failure is non-fatal: fall back to the lexical check.
	var probedHomes []string
	_, home, _, probeErr := systemPythonProbe(ctx)
	if errors.Is(probeErr, ErrPhysicalStopUnknown) {
		return probeErr
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if probeErr == nil && home != "" {
		probedHomes = []string{home}
	}
	if venvMatchesSystemContract(venvDir, uvSystemPythonPath, probedHomes...) {
		return nil
	}
	venvExists := false
	if info, statErr := os.Lstat(venvDir); statErr == nil {
		venvExists = true
		if logPath != "" {
			kind := "directory"
			if !info.IsDir() {
				kind = "non-directory"
			}
			appendSetupLog(logPath, []byte(fmt.Sprintf("weft: rebuilding .venv: existing %s does not match the system-torch contract (system-site-packages + home=%s)\n", kind, filepath.Dir(uvSystemPythonPath))))
		}
	}
	if venvExists {
		if err := os.RemoveAll(venvDir); err != nil {
			return fmt.Errorf("remove stale .venv: %w", err)
		}
	}
	cmd := exec.Command(uvSystemPythonPath, "-m", "venv", "--system-site-packages", ".venv")
	cmd.Dir = workingDir
	if out, err := runOwnedOutput(ctx, cmd, true); err != nil {
		return fmt.Errorf("create .venv with system site packages: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// ResolveDirenvEnv evaluates .envrc and returns the exported environment.
// The returned slice is a full environment suitable for passing to exec.Cmd.Env.
func ResolveDirenvEnv(workingDir string, envVars []string, logPath string, timeout time.Duration) ([]string, ExitInfo, error) {
	return resolveDirenvEnvLive(context.Background(), workingDir, envVars, logPath, timeout, nil)
}

func resolveDirenvEnvLive(ctx context.Context, workingDir string, envVars []string, logPath string, timeout time.Duration, spendDeadline func() time.Time) ([]string, ExitInfo, error) {
	ctx, finishPhase := WithPhaseLimits(ctx, timeout, spendDeadline)
	defer finishPhase()
	if ctx.Err() != nil {
		ei, err := phaseExit(ctx)
		return nil, ei, err
	}
	baseEnv := mergeEnvVars(os.Environ(), envVars)
	cmd := exec.Command("bash", "-lc", "direnv allow >/dev/null && direnv exec . env -0")
	cmd.Dir = workingDir
	cmd.Env = baseEnv

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := runOwnedPhase(ctx, cmd)
	if errors.Is(err, ErrPhysicalStopUnknown) {
		return nil, ExtractExitInfo(err), err
	}
	if stderr.Len() > 0 {
		appendSetupLog(logPath, stderr.Bytes())
	}
	if ctx.Err() != nil {
		ei, err := phaseExit(ctx)
		return nil, ei, fmt.Errorf("resolve direnv environment: %w", err)
	}
	if err != nil {
		return nil, ExtractExitInfo(err), fmt.Errorf("resolve direnv environment: %w", err)
	}

	resolved := parseNullSeparatedEnv(stdout.Bytes())
	if len(resolved) == 0 {
		return nil, ExitInfo{ExitCode: 1}, fmt.Errorf("resolve direnv environment: empty environment")
	}

	return resolved, ExitInfo{}, nil
}

func boundedPhaseTimeout(configured, fallback time.Duration, wallStart time.Time, wallBudget time.Duration) (timeout time.Duration, wallLimited, expired bool) {
	timeout = configured
	if timeout <= 0 {
		timeout = fallback
	}
	if wallBudget <= 0 {
		return timeout, false, false
	}
	remaining := wallBudget - time.Since(wallStart)
	if remaining <= 0 {
		return 0, true, true
	}
	if timeout <= 0 || remaining < timeout {
		return remaining, true, false
	}
	return timeout, false, false
}

var resolveDirenvEnv = resolveDirenvEnvLive

func parseNullSeparatedEnv(data []byte) []string {
	parts := bytes.Split(data, []byte{0})
	env := make([]string, 0, len(parts))
	for _, part := range parts {
		if len(part) == 0 {
			continue
		}
		env = append(env, string(part))
	}
	return env
}

func appendSetupLog(path string, data []byte) {
	if path == "" || len(data) == 0 {
		return
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.Write(data)
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func dirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

// watchSetupStall calls onStall once when logPath stops growing for
// stallTimeout, and returns a function that stops the watch. Polling the
// log's size is enough to tell "working slowly" from "wedged" without
// parsing content. A log that cannot be stat'd is treated as not-yet-growing
// rather than stalled: an unreadable path is unknown evidence, and killing a
// live process on it would be worse than waiting for the wall-clock timeout.
func watchSetupStall(logPath string, stallTimeout time.Duration, progress SetupProgressProbe, onStall func()) func() {
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(watchdogTickPeriod(stallTimeout))
		defer ticker.Stop()
		lastSize := int64(-1)
		if info, err := os.Stat(logPath); err == nil {
			lastSize = info.Size()
		}
		lastProgress := int64(-1)
		if progress != nil {
			lastProgress = progress()
		}
		lastChange := time.Now()
		for {
			select {
			case <-done:
				return
			case now := <-ticker.C:
				info, err := os.Stat(logPath)
				if err != nil {
					continue
				}
				if size := info.Size(); size != lastSize {
					lastSize = size
					lastChange = now
					continue
				}
				if progress != nil {
					if v := progress(); v >= 0 && v != lastProgress {
						lastProgress = v
						lastChange = now
						continue
					}
				}
				if now.Sub(lastChange) >= stallTimeout {
					onStall()
					return
				}
			}
		}
	}()
	return func() {
		close(done)
		<-stopped
	}
}
