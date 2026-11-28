package main

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/runner"
)

const attemptUVCacheDirName = "uv"

const attemptFlashInferWorkspaceBaseDirName = "flashinfer-workspace"

// attemptEnvironmentEnv returns the assignments that keep every mutable
// environment this attempt can create inside its own exact-attempt tree.
// They are appended after the job's own variables (the last assignment of a
// key wins) and after the project's .env/direnv
// variables, which the runner applies beneath the job's, so neither a caller
// override, a project .env file, direnv, nor a variable inherited from the
// image or the bootstrap can point a later attempt, another job, or the donor
// checkout at this attempt's environment, or this attempt at theirs.
//
//   - FLASHINFER_WORKSPACE_BASE is always private to this exact attempt.
//     FlashInfer derives its version/architecture cache (including generated
//     Ninja manifests and their absolute include paths) beneath this base.
//     Those mutable workspaces cannot be shared across retries because a
//     manifest may retain paths into a removed attempt tree.
//   - UV_CACHE_DIR is always the attempt's private uv cache. uv keeps PEP 723
//     script environments, `uv run --with` and `--isolated` ephemeral
//     environments, and uvx/tool-run environments inside its cache, and a
//     command can reach uv through any wrapper (a shell script, a Python
//     launcher, a Makefile) whose text names none of this. Pointing the
//     whole cache inside the tree is the only assignment that covers every
//     such route without classifying the command or relying on uv's private
//     cache layout. The bootstrap's shared uv cache is never visible to the
//     workload, so no cached environment or unpacked archive is ever reached
//     through a shared path.
//   - UV_PROJECT_ENVIRONMENT is the attempt's project .venv unless the
//     caller chose a path inside the attempt tree.
//   - VIRTUAL_ENV that names an environment outside the tree is redirected to
//     the attempt's project environment.
//   - UV_LINK_MODE is copy (clone/reflink copies are also disjoint), so an
//     installed file is never a hardlink to a cache entry that an edit
//     through the environment would change underneath the cache.
//   - uv tool installs, conda environments (copied, not linked, from the
//     package cache) and pixi/rattler caches live under the attempt's
//     environment directory.
//
// Receiver admission (admitAttemptLayout) refuses every new rental job whose
// payload does not name its own exact-attempt tree before any source
// extraction, environment setup, or execution, so every job that reaches
// setup prewarm or the command has a tree here. The empty result for a job
// without one is not an admission route: no such job is executed by the
// rental job loop.
func attemptEnvironmentEnv(job cloud.AgentJob, env []string) []string {
	root := attemptTreeRoot(job)
	if root == "" {
		return nil
	}
	workDir := filepath.Clean(runnerExpandTilde(strings.TrimSpace(job.Dir)))
	// The runner applies project .env files beneath the job's variables, so
	// judge the values the command will actually see.
	if dotenv, err := runner.LoadDotenvFiles(workDir); err == nil && len(dotenv) > 0 {
		env = append(append([]string(nil), dotenv...), env...)
	}
	envDir := filepath.Join(root, cloud.AttemptEnvironmentDirName)
	projectEnv := filepath.Join(workDir, ".venv")
	inTree := func(value string) bool {
		value = strings.TrimSpace(value)
		if value == "" {
			return false
		}
		value = runnerExpandTilde(value)
		if !filepath.IsAbs(value) {
			value = filepath.Join(workDir, value)
		}
		value = filepath.Clean(value)
		return value == root || pathWithin(root, value)
	}

	var out []string
	if value, ok := effectiveEnvValue(env, "UV_PROJECT_ENVIRONMENT"); !ok || !inTree(value) {
		out = append(out, "UV_PROJECT_ENVIRONMENT="+projectEnv)
	}
	if value, ok := effectiveEnvValue(env, "VIRTUAL_ENV"); ok && strings.TrimSpace(value) != "" && !inTree(value) {
		out = append(out, "VIRTUAL_ENV="+projectEnv)
	}
	if value, _ := effectiveEnvValue(env, "UV_LINK_MODE"); value != "copy" && value != "clone" {
		out = append(out, "UV_LINK_MODE=copy")
	}
	return append(out,
		"FLASHINFER_WORKSPACE_BASE="+filepath.Join(envDir, attemptFlashInferWorkspaceBaseDirName),
		"UV_CACHE_DIR="+filepath.Join(envDir, attemptUVCacheDirName),
		"UV_TOOL_DIR="+filepath.Join(envDir, "uv-tools"),
		"UV_TOOL_BIN_DIR="+filepath.Join(envDir, "uv-tools", "bin"),
		"CONDA_ENVS_PATH="+filepath.Join(envDir, "conda-envs"),
		"CONDA_ALWAYS_COPY=true",
		"PIXI_CACHE_DIR="+filepath.Join(envDir, "rattler-cache"),
		"RATTLER_CACHE_DIR="+filepath.Join(envDir, "rattler-cache"),
	)
}

// effectiveEnvValue returns the value a child process would see for key:
// the last assignment in env, else the value inherited from this process.
func effectiveEnvValue(env []string, key string) (string, bool) {
	prefix := key + "="
	for i := len(env) - 1; i >= 0; i-- {
		if strings.HasPrefix(env[i], prefix) {
			return strings.TrimPrefix(env[i], prefix), true
		}
	}
	return os.LookupEnv(key)
}
