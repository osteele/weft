package main

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
)

// Per-job runtime roots (~/.cache/weft/jobs/<id>) hold a job's prepared source
// and outputs. Normal completion removes them, but refused cleanups, legacy
// roots prepared before generation records, and interrupted runs leave them
// behind. A root is retired once its job has run and this host holds nothing
// for it: no running, current, pending, or queued attempt that names or works
// inside it, no hedge retention, no unpublished outputs, and no finished
// attempt the runner still records (settledRuntimeHolds). settledRuntimeMinAge
// keeps a root whose job only just left the runner's state from racing its
// own cleanup or a retry.
const (
	settledRuntimeMinAge             = time.Hour
	settledRuntimeRetirementInterval = time.Hour
)

type settledRuntimeResult struct {
	Retired int
	Held    int
}

// retireSettledRuntimeRoots retires the settled per-job runtime roots under
// jobsDir. A root with a generation record is removed as that generation, so a
// newer preparation is never removed; a legacy root is removed only while
// holding its job's fence, after the holds are re-checked under it. Any hold,
// unknown state, or ownership mismatch keeps the root.
func retireSettledRuntimeRoots(jobsDir, queueDir string, now time.Time, minAge time.Duration) (settledRuntimeResult, error) {
	var result settledRuntimeResult
	entries, err := os.ReadDir(jobsDir)
	if errors.Is(err, os.ErrNotExist) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	var errs []error
	for _, entry := range entries {
		jobID, err := strconv.ParseInt(entry.Name(), 10, 64)
		if err != nil || jobID <= 0 || strconv.FormatInt(jobID, 10) != entry.Name() {
			continue
		}
		root := filepath.Join(jobsDir, entry.Name())
		if root != runner.PerJobRuntimeRoot(jobID) {
			continue
		}
		info, err := os.Lstat(root)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
			continue
		}
		if !info.IsDir() || now.Sub(info.ModTime()) < minAge {
			continue
		}
		// Observe the generation before judging it: removal below is
		// conditional on this exact generation, so one prepared after the
		// hold check is preserved as a mismatch rather than adopted.
		gen, recorded, err := runner.ReadRuntimeGeneration(jobID)
		if err != nil {
			result.Held++
			continue
		}
		if recorded && gen.PreparedUnix > 0 && now.Sub(time.Unix(gen.PreparedUnix, 0)) < minAge {
			continue
		}
		if err := settledRuntimeHolds(jobID, root, queueDir); err != nil {
			result.Held++
			continue
		}
		if recorded {
			err = runner.RemoveRuntimeGeneration(root, gen.Owner)
		} else {
			err = retireSettledLegacyRoot(jobID, root, info, queueDir)
		}
		if err != nil {
			slog.Debug("settled runtime root kept", "component", "agent", "job_id", jobID, "root", root, "error", err)
			result.Held++
			continue
		}
		result.Retired++
	}
	return result, errors.Join(errs...)
}

// retireSettledLegacyRoot removes a root that no generation record owns. The
// root must still be the directory observed by the scan, and the holds are
// re-checked under the job's fence so no preparation can interleave.
func retireSettledLegacyRoot(jobID int64, root string, info os.FileInfo, queueDir string) error {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return errors.New("root identity unavailable")
	}
	return runner.RetireLegacyRuntimeRoot(runner.LegacyRuntimeRetirement{
		JobID: jobID,
		Root:  runner.RootIdentity{Dev: uint64(st.Dev), Ino: st.Ino},
		Holds: func() error {
			return settledRuntimeHolds(jobID, root, queueDir)
		},
		Verify: func(runner.RuntimeEntry) error { return nil },
		Apply:  true,
	})
}

// settledRuntimeHolds reports why a root is not settled: any hold the
// operator retirement honours (legacyRuntimeHolds), or a finished attempt the
// runner still records. Startup publication recovery retries publication from
// finished records, and nothing records when publication of one has
// completed, so a finished record is kept as a hold until the runner ages it
// out.
func settledRuntimeHolds(jobID int64, root, queueDir string) error {
	if _, err := legacyRuntimeHolds(jobID, root, queueDir); err != nil {
		return err
	}
	state, err := runner.LoadState(filepath.Join(queueDir, opsqueue.StateFileName()))
	if err != nil {
		return err
	}
	if _, finished := state.Finished[strconv.FormatInt(jobID, 10)]; finished {
		return errors.New("finished attempt still recorded; publication recovery may need its tree")
	}
	return nil
}

// startSettledRuntimeRetirement runs a retirement round every interval, the
// first one interval after start (after startup publication recovery), until
// the returned stop is called.
func startSettledRuntimeRetirement(queueDir string, interval time.Duration) (stop func()) {
	jobsDir := filepath.Dir(runner.PerJobRuntimeRoot(1))
	done := make(chan struct{})
	finished := make(chan struct{})
	round := func() {
		if jobsDir == "." {
			return
		}
		result, err := retireSettledRuntimeRoots(jobsDir, queueDir, time.Now(), settledRuntimeMinAge)
		switch {
		case err != nil:
			slog.Warn("settled runtime retirement incomplete", "component", "agent",
				"retired", result.Retired, "kept", result.Held, "error", err)
		case result.Retired > 0:
			slog.Info("retired settled runtime roots", "component", "agent",
				"retired", result.Retired, "kept", result.Held)
		}
	}
	go func() {
		defer close(finished)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				round()
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(done)
			<-finished
		})
	}
}
