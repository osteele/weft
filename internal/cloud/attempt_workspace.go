package cloud

import (
	"fmt"
	"path"
	"strings"
)

// RentalAttemptsDir is the rental workspace directory that holds one
// exact-attempt tree per physical attempt. Source extraction, environment
// setup (for example the project's .venv), input and payload staging, the
// user command, and post-job publication all run inside that attempt's tree,
// so no attempt observes another attempt's ignored outputs, environment, or
// source mutations, including an earlier physical attempt of the same
// logical job. Source caches stay content-addressed by exact source key
// elsewhere; only extraction and runtime roots are attempt-specific.
const RentalAttemptsDir = ProjectRootDir + "/.weft/attempts"

// AttemptPayloadDirName is the attempt-owned WEFT_PAYLOAD_DIR inside an
// exact-attempt tree. No source root may be mounted under this basename.
const AttemptPayloadDirName = ".weft-payloads"

// AttemptEnvironmentDirName holds the attempt's own mutable environments
// that would otherwise live in host-wide locations: the attempt's private uv
// cache (where uv keeps downloaded and unpacked archives and every PEP 723
// script, `uv run --with`/`--isolated`, and uvx/tool-run environment, however
// the command reaches uv), uv tool installs, conda environments, and
// pixi/rattler caches. It is removed with the tree. No source root may be
// mounted under this basename.
const AttemptEnvironmentDirName = ".weft-env"

// RentalCacheDir holds the rental's shared download caches. Hugging Face
// blobs are shared across attempts as an optimization. The shared uv cache is
// exported by the bootstrap for the rental's own infrastructure and copied by
// donor seeding, but no rental attempt uses it: uv keeps mutable script and
// ephemeral environments inside its cache, so every attempt runs with a
// private uv cache in its AttemptEnvironmentDirName and materializes its
// environments as independent copies inside its own tree.
const (
	RentalCacheDir   = ProjectRootDir + "/.cache"
	RentalUVCacheDir = RentalCacheDir + "/uv"
	RentalHFHomeDir  = RentalCacheDir + "/huggingface"
)

// AttemptDirName is the basename of the exact-attempt tree that belongs to
// logical job jobID and physical attempt (run) runID. It binds the tree to
// both identities, so a tree is never shared by two jobs or by two physical
// attempts of the same job.
func AttemptDirName(jobID, runID int64) string {
	return fmt.Sprintf("job-%d-run-%d", jobID, runID)
}

// AttemptRootDir returns the exact-attempt tree for one physical attempt. A
// missing logical or physical identity is an error: there is no job-only or
// run-zero tree to fall back to.
func AttemptRootDir(jobID, runID int64) (string, error) {
	if jobID <= 0 {
		return "", fmt.Errorf("exact-attempt tree requires a positive job id, got %d", jobID)
	}
	if runID <= 0 {
		return "", fmt.Errorf("exact-attempt tree for job %d requires a positive physical run id, got %d", jobID, runID)
	}
	return path.Join(RentalAttemptsDir, AttemptDirName(jobID, runID)), nil
}

// AttemptSourceDir returns where the source root mounted as mountBasename is
// materialized for one physical attempt. The project root and every sibling
// root share the same attempt tree, so paths such as ../<sibling> resolve
// exactly as they do on the submitting machine.
func AttemptSourceDir(jobID, runID int64, mountBasename string) (string, error) {
	root, err := AttemptRootDir(jobID, runID)
	if err != nil {
		return "", err
	}
	if !safeAttemptMountBasename(mountBasename) {
		return "", fmt.Errorf("source root basename %q cannot be mounted in an exact-attempt tree", mountBasename)
	}
	return path.Join(root, mountBasename), nil
}

func safeAttemptMountBasename(name string) bool {
	switch name {
	case "", ".", "..", AttemptPayloadDirName, AttemptEnvironmentDirName:
		return false
	}
	return !strings.ContainsAny(name, "/\\\x00")
}
