package ops

import (
	"errors"
	"fmt"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
)

// ErrSourceReuseUnsupported identifies a refusal to admit an explicit
// source-reuse job (`weft run --source-of`) to a destination that cannot
// execute its recorded immutable closure. The job stays queued with the
// refusal as its dispatch cause; nothing was written to the destination.
var ErrSourceReuseUnsupported = errors.New("source reuse unsupported on destination")

// jobReusesRecordedSource reports explicit immutable-source reuse. A fresh
// submit-time Pin alone does not qualify, so ordinary jobs keep their
// established dispatch (including Slurm's shared live working tree).
func jobReusesRecordedSource(job *db.Job) bool {
	return job != nil && job.Metadata != nil && job.Metadata.Source != nil && job.Metadata.Source.ReusedFrom != nil
}

// sourceReuseAdmissionError is the execution-side backstop for the
// placement source-closure clause. destinationBackend must describe the
// destination as resolved now (resolveSourceReuseDestinationBackend), not
// the row's stored or defaulted backend. Only the native queue runner,
// which receives the pinned manifest and runs it in a per-job runtime root,
// admits the closure on inventory hosts; Slurm submits from the shared live
// working tree, and unknown support is refused rather than assumed native.
// Callers must check this before any source write, artifact staging, queue
// append, sbatch, or execution-state mutation.
func sourceReuseAdmissionError(job *db.Job, destinationBackend string) error {
	if !jobReusesRecordedSource(job) {
		return nil
	}
	jobID := ids.FormatJobID(job.ID)
	if _, ok, err := pinnedQueueSourceManifest(job); err != nil {
		return fmt.Errorf("%w: job %s recorded source closure is unusable: %v", ErrSourceReuseUnsupported, jobID, err)
	} else if !ok {
		return fmt.Errorf("%w: job %s reuses a source closure but carries no pinned manifest", ErrSourceReuseUnsupported, jobID)
	}
	switch destinationBackend {
	case db.BackendQueueRunner:
		return nil
	case db.BackendSlurm:
		return fmt.Errorf("%w: host %s resolves to the slurm backend, which executes from the shared live working tree and cannot run job %s from its recorded closure; place it on a native queue-runner host or a rental",
			ErrSourceReuseUnsupported, job.Host, jobID)
	case "":
		return fmt.Errorf("%w: execution backend for host %s is unknown, so job %s cannot be confirmed to run from its recorded closure; configure backend = \"queue-runner\" for the host or deploy its weft-agent",
			ErrSourceReuseUnsupported, job.Host, jobID)
	default:
		return fmt.Errorf("%w: host %s backend %s is not known to admit job %s's recorded closure",
			ErrSourceReuseUnsupported, job.Host, destinationBackend, jobID)
	}
}
