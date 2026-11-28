package campaign

import (
	"context"
	"database/sql"
	"sync"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
)

// DiskEstimationSession shares the expensive database-backed inputs of one
// preparation pass across the initial group estimates, the singleton per-job
// estimates, and the derived candidate regroupings (CandidateGroupings /
// MergeCompatibleGroupsWithDisk / PackSingleGPUJobs).
//
// It caches only primitive facts at their semantic keys:
//   - the historical peak-disk read, keyed by project+raw command (the fixed
//     history query matches the job's raw command, so the normalized
//     signature alone is not a complete key);
//   - project-scoped job_status observed_inputs rows keyed by signature,
//     including data errors retained only for the affected signature;
//   - the summed admission-payload bytes, keyed by job ID.
//
// Whole-group disk results are never cached: every estimate still builds its
// own input union, image overhead, runtime floor, explicit floor/ceiling and
// heavy-dependency dedup, so derived candidate shapes keep their exact
// semantics.
//
// The session is deliberately pass-scoped: nothing is stored globally, there
// is no TTL or invalidation policy, and the caller must not reuse a session
// after its context is done or after it stops estimating for the same
// preparation pass — cached values would grow stale as the live database
// changes. Failed reads invalidate the pass through Err; they are not cached
// as confirmed empty results.
type DiskEstimationSession struct {
	ctx      context.Context
	localDB  *sql.DB
	r2Client *r2.Client

	mu                sync.Mutex
	historyByKey      map[diskHistoryKey]diskHistoryPeak
	observedByProject map[string]map[string]observedInputHistory
	payloadByJob      map[int64]int64
	firstErr          error
}

// observedInputHistory retains decoded rows or the data error for one
// command-history signature.
type observedInputHistory struct {
	inputs [][]string
	err    error
}

// diskHistoryPeak is one cached historical peak-disk read. anomalies is
// treated as read-only by every consumer; the cached slice is handed to
// callers that only merge it into their own anomaly lists.
type diskHistoryPeak struct {
	peakBytes int64
	anomalies []DiskTelemetryAnomaly
}

// NewDiskEstimationSession starts a pass-scoped estimation session. ctx
// governs every read performed through the session, including the callback
// returned by DiskEstimator; localDB may be nil (estimates then degrade to
// input-only sizing exactly like the package-level functions). The parent
// should construct it once per preparation pass, run the group estimates
// through it, and hand DiskEstimator() to CandidateGroupings.
func NewDiskEstimationSession(ctx context.Context, localDB *sql.DB, r2Client *r2.Client) *DiskEstimationSession {
	return &DiskEstimationSession{
		ctx:               ctx,
		localDB:           localDB,
		r2Client:          r2Client,
		historyByKey:      make(map[diskHistoryKey]diskHistoryPeak),
		observedByProject: make(map[string]map[string]observedInputHistory),
		payloadByJob:      make(map[int64]int64),
	}
}

// EstimateGroupDisks fills DiskGB for each group and JobDiskGB for jobs
// inside multi-job groups, with the same contract (and anomaly surfacing) as
// the package-level EstimateGroupDisks, but sharing the session's reads
// across the group and singleton estimates. On error the partially filled
// groups are discarded, exactly like the package-level function.
func (s *DiskEstimationSession) EstimateGroupDisks(groups []InstanceGroup) ([]InstanceGroup, error) {
	if err := s.Err(); err != nil {
		return nil, err
	}
	groups, err := estimateGroupsDisksWith(s.ctx, groups, s.localDB, s.r2Client, s)
	if err == nil {
		err = s.Err()
	}
	if err != nil {
		return nil, err
	}
	return groups, nil
}

// EstimateGroupDisk computes one group's disk estimate with the same contract
// as the package-level EstimateGroupDisk, sharing the session's reads.
func (s *DiskEstimationSession) EstimateGroupDisk(group InstanceGroup) (int, []DiskTelemetryAnomaly, error) {
	if err := s.Err(); err != nil {
		return 0, nil, err
	}
	diskGB, anomalies, err := estimateGroupDiskWith(s.ctx, group, s.localDB, s.r2Client, s, nil)
	if err == nil {
		err = s.Err()
	}
	if err != nil {
		return 0, anomalies, err
	}
	return diskGB, anomalies, nil
}

// DiskEstimator returns the error-aware callback CandidateGroupings and the
// *WithDisk shaping helpers accept. It runs the full estimator against the
// session's shared reads, so derived candidate estimates do not re-read the
// database for facts the pass already established.
//
// Candidate-specific failures are returned to the shaping caller. Only failed
// shared reads or cancellation invalidate the entire session through Err.
func (s *DiskEstimationSession) DiskEstimator() GroupDiskEstimatorFunc {
	return func(group InstanceGroup) (int, error) {
		diskGB, _, err := s.EstimateGroupDisk(group)
		if err != nil {
			return 0, err
		}
		return diskGB, nil
	}
}

// Err reports a failed shared database read or cancellation. A failed read
// invalidates the preparation pass; candidate-specific data errors do not.
func (s *DiskEstimationSession) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.firstErr != nil {
		return s.firstErr
	}
	return s.ctx.Err()
}

func (s *DiskEstimationSession) retainErr(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	s.mu.Unlock()
}

func (s *DiskEstimationSession) historyPeak(key diskHistoryKey) (diskHistoryPeak, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	hit, ok := s.historyByKey[key]
	return hit, ok
}

func (s *DiskEstimationSession) setHistoryPeak(key diskHistoryKey, peak diskHistoryPeak) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.historyByKey[key] = peak
}

// observedInputs returns the cached per-signature observed_inputs history for
// a project. The returned map is read-only.
func (s *DiskEstimationSession) observedInputs(project string) (map[string]observedInputHistory, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cached, ok := s.observedByProject[project]
	return cached, ok
}

func (s *DiskEstimationSession) setObservedInputs(project string, parsed map[string]observedInputHistory) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observedByProject[project] = parsed
}

func (s *DiskEstimationSession) payloadForJob(jobID int64) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	total, ok := s.payloadByJob[jobID]
	return total, ok
}

func (s *DiskEstimationSession) setPayloadForJob(jobID int64, total int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.payloadByJob[jobID] = total
}

// diskHistoryKey preserves the fixed query's project and raw-command identity
// without allocating a concatenated key for every candidate estimate.
type diskHistoryKey struct {
	project string
	command string
}

// passHistoryPeak returns the historical peak-disk bytes for one
// project+command read, found (derived exactly as the uncached read derives
// it: peak > 0), and any telemetry anomalies. With a non-nil pass the result
// is cached per project+command for the rest of the pass. Failed reads
// invalidate the session instead of establishing "no history".
func passHistoryPeak(ctx context.Context, localDB *sql.DB, project, command, sig string, pass *DiskEstimationSession) (int64, []DiskTelemetryAnomaly, bool, error) {
	key := diskHistoryKey{project: project, command: command}
	if pass != nil {
		if cached, ok := pass.historyPeak(key); ok {
			return cached.peakBytes, cached.anomalies, cached.peakBytes > 0, nil
		}
	}
	peakBytes, anomalies, _, err := estimateHistoricalPeakDiskBytes(ctx, localDB, project, command, sig)
	if err != nil {
		if pass != nil {
			pass.retainErr(err)
		}
		return 0, anomalies, false, err
	}
	if pass != nil {
		pass.setHistoryPeak(key, diskHistoryPeak{peakBytes: peakBytes, anomalies: anomalies})
	}
	return peakBytes, anomalies, peakBytes > 0, nil
}

// passProjectObservedInputs returns observed_inputs rows for one project keyed
// by command history signature, reading each project at most once per pass.
// SQL/read failures invalidate the pass and are not cached; a complete read,
// including signature-scoped JSON errors, is cached.
func passProjectObservedInputs(ctx context.Context, localDB *sql.DB, project string, pass *DiskEstimationSession) (map[string]observedInputHistory, bool) {
	if pass != nil {
		if cached, ok := pass.observedInputs(project); ok {
			return cached, true
		}
	}
	parsed, err := queryProjectObservedInputs(ctx, localDB, project)
	if err != nil {
		if pass != nil {
			pass.retainErr(err)
		}
		return nil, false
	}
	if pass != nil {
		pass.setObservedInputs(project, parsed)
	}
	return parsed, true
}

// passPayloadBytesForJob returns the summed admission-payload bytes for one
// job ID, reading each job at most once per pass. The bool reports a cache
// hit (err is always nil then); failures are never cached.
func passPayloadBytesForJob(ctx context.Context, localDB *sql.DB, jobID int64, pass *DiskEstimationSession) (int64, bool, error) {
	if pass != nil {
		if cached, ok := pass.payloadForJob(jobID); ok {
			return cached, true, nil
		}
	}
	payloads, err := db.ListJobPayloads(ctx, localDB, jobID)
	if err != nil {
		if pass != nil {
			pass.retainErr(err)
		}
		return 0, false, err
	}
	var jobBytes int64
	for _, payload := range payloads {
		jobBytes += payload.SizeBytes
	}
	if pass != nil {
		pass.setPayloadForJob(jobID, jobBytes)
	}
	return jobBytes, false, nil
}
