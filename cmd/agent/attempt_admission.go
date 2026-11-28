package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/oplog"
)

// errAttemptLayoutRefused marks a new rental job whose payload does not
// positively name the protocol-6 exact-attempt layout: its own job and run
// identity, a project directory and source roots directly inside the tree
// cloud.AttemptRootDir names for that identity, and nothing else.
//
// The agent advertising protocol 6 is not evidence that the controller that
// sent a job speaks it. A pre-cutover controller that only checks for an
// older protocol floor still sends shared-layout payloads (a project
// directory every attempt of the project shares, no run identity, or source
// updates aimed at a shared root). Such a payload is refused at admission,
// before any source extraction, environment setup, execution, or publication,
// with the existing never-started rejection receipt; it is never executed
// with per-workdir fencing as a compatibility route.
var errAttemptLayoutRefused = errors.New("payload does not name a protocol-6 exact-attempt tree")

// admitAttemptLayout returns the exact-attempt tree a new rental job runs in,
// or an error wrapping errAttemptLayoutRefused when the payload is missing,
// older than, or contradicts the protocol-6 layout. It reads only the payload:
// it never touches the filesystem.
func admitAttemptLayout(job cloud.AgentJob) (string, error) {
	refuse := func(format string, args ...any) (string, error) {
		return "", fmt.Errorf("%w: job %d run %d: %s", errAttemptLayoutRefused, job.ID, job.RunID, fmt.Sprintf(format, args...))
	}
	if job.ID <= 0 {
		return refuse("no positive logical job id")
	}
	if job.RunID <= 0 {
		return refuse("no physical attempt (run) id")
	}
	if err := exactAttemptPath(job.Dir); err != nil {
		return refuse("project directory %q %v", job.Dir, err)
	}
	root := filepath.Dir(job.Dir)
	if want := cloud.AttemptDirName(job.ID, job.RunID); filepath.Base(root) != want {
		return refuse("project directory %q is not inside this attempt's own tree %s", job.Dir, want)
	}
	if _, err := cloud.AttemptSourceDir(job.ID, job.RunID, filepath.Base(job.Dir)); err != nil {
		return refuse("%v", err)
	}
	projectMounted := len(job.SourceMounts) == 0
	seen := make(map[string]bool, len(job.SourceMounts))
	for i, mount := range job.SourceMounts {
		dir := mount.RemoteDir
		if err := exactAttemptPath(dir); err != nil {
			return refuse("source root %d %q %v", i+1, dir, err)
		}
		if filepath.Dir(dir) != root {
			return refuse("source root %d %q is outside this attempt's tree %s", i+1, dir, root)
		}
		if _, err := cloud.AttemptSourceDir(job.ID, job.RunID, filepath.Base(dir)); err != nil {
			return refuse("source root %d: %v", i+1, err)
		}
		if seen[dir] {
			return refuse("source root %d %q is mounted twice", i+1, dir)
		}
		seen[dir] = true
		if dir == job.Dir {
			projectMounted = true
		}
	}
	if !projectMounted {
		return refuse("no source root is mounted at the project directory %q", job.Dir)
	}
	if err := sourceManifestRootSetError(job); err != nil {
		return refuse("%v", err)
	}
	// Cleanup, payload staging and the environment guard all derive the tree
	// from attemptTreeRoot; admission must agree with it exactly.
	if got := attemptTreeRoot(job); got != root {
		return refuse("attempt tree resolves to %q, not %q", got, root)
	}
	return root, nil
}

// exactAttemptPath requires the literal absolute, clean form a protocol-6
// controller sends. A relative, home-relative, or uncleaned path (for
// example one that climbs out with "..") cannot name an exact-attempt
// directory.
func exactAttemptPath(p string) error {
	switch {
	case p == "":
		return errors.New("is empty")
	case !filepath.IsAbs(p):
		return errors.New("is not an absolute path")
	case filepath.Clean(p) != p:
		return errors.New("is not a clean path")
	}
	return nil
}

// admitGraceJobsLayout admits a reuse/move/handoff jobs request as a whole:
// every job must name its own exact-attempt tree, no two jobs may name the
// same tree, and every source update must target a source root of a job in
// the same request. A request is never half-admitted.
func admitGraceJobsLayout(payload controlplane.GraceJobsRequest) error {
	owners := make(map[string]int64, len(payload.Jobs))
	mounts := map[string]bool{}
	for _, job := range payload.Jobs {
		root, err := admitAttemptLayout(job)
		if err != nil {
			return err
		}
		if other, taken := owners[root]; taken {
			return fmt.Errorf("%w: jobs %d and %d both name attempt tree %s", errAttemptLayoutRefused, other, job.ID, root)
		}
		owners[root] = job.ID
		for _, mount := range expandedSourceMountsForJob(job) {
			mounts[mount.RemoteDir] = true
		}
	}
	for i, upd := range payload.Sources {
		if !mounts[upd.RemoteDir] {
			return fmt.Errorf("%w: source update %d targets %q, which is not a source root of a job in this request", errAttemptLayoutRefused, i+1, upd.RemoteDir)
		}
	}
	return nil
}

// admitManifestJobs applies the same layout admission to the jobs of the
// launch manifest. A refused job is never registered, staged, set up, or
// run: it is left unstarted (no .started marker, no completion record), and
// the caller reports it through the existing never-started completion
// summary. No two admitted jobs may name the same tree.
func admitManifestJobs(jobs []cloud.AgentJob) (admitted, refused []cloud.AgentJob) {
	owners := make(map[string]int64, len(jobs))
	for _, job := range jobs {
		root, err := admitAttemptLayout(job)
		if err == nil {
			if other, taken := owners[root]; taken {
				err = fmt.Errorf("%w: jobs %d and %d both name attempt tree %s", errAttemptLayoutRefused, other, job.ID, root)
			}
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "refusing manifest job %d before start: %v\n", job.ID, err)
			oplog.LogJob(oplog.OpJobStartFailed, job.ID, "", oplog.WithDetail("refused before start: exact-attempt layout required"), oplog.WithError(err))
			refused = append(refused, job)
			continue
		}
		owners[root] = job.ID
		admitted = append(admitted, job)
	}
	return admitted, refused
}
