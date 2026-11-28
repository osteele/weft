package campaign

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"modernc.org/sqlite"
)

// The read-reuse guarantees of DiskEstimationSession are proven against the
// real SQL engine with a bounded read observer: a driver wrapper that counts
// executed queries in a few fixed shapes and passes everything else through
// untouched. It observes actual executions — not source strings, not mock
// echoes — so a regression that re-scans a project (or re-reads a job's
// history/payloads for every estimate in a pass) re-fails these tests, and a
// "cache" that never actually served a hit cannot pass them either.

const (
	observedReadSanity          = "sanity_probe"
	observedReadJobStatusScan   = "job_status_project_scan"
	observedReadDiskHistoryScan = "disk_history_scan"
	observedReadJobPayloads     = "job_payloads_by_job_id"
)

func observedReadBucket(query string) string {
	switch {
	case strings.TrimSpace(query) == "SELECT 1":
		return observedReadSanity
	case strings.Contains(query, "FROM job_status WHERE project"):
		return observedReadJobStatusScan
	case strings.Contains(query, "FROM job_timeseries_summaries"):
		return observedReadDiskHistoryScan
	case strings.Contains(query, "FROM job_payloads WHERE job_id"):
		return observedReadJobPayloads
	default:
		return ""
	}
}

type observedReadCounters struct {
	mu               sync.Mutex
	counts           map[string]int
	failObservedRows bool
}

func (c *observedReadCounters) add(bucket string) {
	c.mu.Lock()
	c.counts[bucket]++
	c.mu.Unlock()
}

func (c *observedReadCounters) count(bucket string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[bucket]
}

type observedReadDriver struct {
	driver.Driver
	counters *observedReadCounters
}

func (d *observedReadDriver) Open(name string) (driver.Conn, error) {
	inner, err := d.Driver.Open(name)
	if err != nil {
		return nil, err
	}
	return &observedReadConn{Conn: inner, counters: d.counters}, nil
}

type observedReadConn struct {
	driver.Conn
	counters *observedReadCounters
}

func (c *observedReadConn) record(query string) {
	if bucket := observedReadBucket(query); bucket != "" {
		c.counters.add(bucket)
	}
}

func (c *observedReadConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.record(query)
	queryer, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	rows, err := queryer.QueryContext(ctx, query, args)
	if err == nil && c.counters.failObservedRows && observedReadBucket(query) == observedReadJobStatusScan {
		return &interruptedObservedRows{Rows: rows}, nil
	}
	return rows, err
}

type interruptedObservedRows struct {
	driver.Rows
	read bool
}

func (r *interruptedObservedRows) Next(dest []driver.Value) error {
	if r.read {
		return io.ErrUnexpectedEOF
	}
	r.read = true
	return r.Rows.Next(dest)
}

func (c *observedReadConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	execer, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	return execer.ExecContext(ctx, query, args)
}

func (c *observedReadConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if preparer, ok := c.Conn.(driver.ConnPrepareContext); ok {
		return preparer.PrepareContext(ctx, query)
	}
	return c.Conn.Prepare(query)
}

func (c *observedReadConn) ResetSession(ctx context.Context) error {
	if resetter, ok := c.Conn.(driver.SessionResetter); ok {
		return resetter.ResetSession(ctx)
	}
	return nil
}

func (c *observedReadConn) IsValid() bool {
	if validator, ok := c.Conn.(driver.Validator); ok {
		return validator.IsValid()
	}
	return true
}

var observedReadDriverSeq int

// newObservedReadHandle opens a counting read handle on the database file
// backing db.SetupTestDB. Estimates whose reads should be counted must run
// with this handle as their localDB.
func newObservedReadHandle(t *testing.T) (*sql.DB, *observedReadCounters) {
	t.Helper()
	path := db.Path()
	if strings.TrimSpace(path) == "" {
		t.Fatal("db.Path() is empty; cannot open an observed read handle")
	}
	counters := &observedReadCounters{counts: map[string]int{}}
	observedReadDriverSeq++
	driverName := fmt.Sprintf("weft-observed-reads-%d", observedReadDriverSeq)
	sql.Register(driverName, &observedReadDriver{
		Driver:   &sqlite.Driver{},
		counters: counters,
	})
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(OFF)&_pragma=synchronous(OFF)&_pragma=foreign_keys(ON)&_txlock=immediate", path)
	handle, err := sql.Open(driverName, dsn)
	if err != nil {
		t.Fatalf("open observed read handle: %v", err)
	}
	t.Cleanup(func() { handle.Close() })

	// Sanity probe: if the wrapper cannot observe executions, every count
	// assertion below would silently read as zero and be vacuous. Fail
	// loudly instead.
	probe, err := handle.Query("SELECT 1")
	if err != nil {
		t.Fatalf("observed read handle probe failed: %v", err)
	}
	probe.Close()
	if got := counters.count(observedReadSanity); got != 1 {
		t.Fatalf("observed read handle does not see query executions (probe count = %d); count assertions would be vacuous", got)
	}
	return handle, counters
}

// seedSessionJob records a queued job in project with command and returns its
// row ID, so job_status exposes the project/command pair to the
// observed-input lookups.
func seedSessionJob(t *testing.T, database *sql.DB, project, command string) int64 {
	t.Helper()
	jobID, err := db.RecordQueued(database, "", "/tmp/"+project, command, "disk-session test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.SetJobProject(database, jobID, project); err != nil {
		t.Fatalf("set job project: %v", err)
	}
	return jobID
}

// seedObservedInputs attaches observed_inputs to the job's latest attempt so
// the job_status view exposes them, exactly as a disk-full postmortem would.
func seedObservedInputs(t *testing.T, database *sql.DB, jobID int64, inputs []string) {
	t.Helper()
	encoded, err := json.Marshal(inputs)
	if err != nil {
		t.Fatalf("marshal observed inputs: %v", err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, status, end_time, observed_inputs)
		 VALUES (?, 1, 'completed', strftime('%s','now'), ?)`,
		jobID, string(encoded),
	); err != nil {
		t.Fatalf("seed observed inputs: %v", err)
	}
}

func seedNamedAssetSize(t *testing.T, database *sql.DB, name string, sizeBytes int64) {
	t.Helper()
	if err := db.UpsertNamedAsset(database, db.NamedAsset{
		Name:        name,
		ContentHash: strings.Repeat("a", 64),
		SizeBytes:   sizeBytes,
		ContentType: string(dataloc.ContentTypeDirectory),
		TargetPath:  "data/" + name,
	}); err != nil {
		t.Fatalf("upsert named asset: %v", err)
	}
}

// Three signatures share one project; only two of them belong to the pass.
// The whole pass — group estimate, singleton estimates and derived candidate
// estimates — must read the project's observed inputs exactly once, filter
// them to the group's exact signatures, and still produce the same disk
// outcomes as independent estimates (the observed inputs are really merged
// and the decoy signature's input really kept out).
func TestDiskEstimationSession_OneProjectScanPerPassWithExactSignatureFiltering(t *testing.T) {
	database := db.SetupTestDB(t)
	observed, counters := newObservedReadHandle(t)

	const project = "obs-proj"
	jobA := seedSessionJob(t, database, project, "python train.py --model small")
	jobB := seedSessionJob(t, database, project, "python train.py --model large")
	decoyJob := seedSessionJob(t, database, project, "python train.py --model decoy")

	seedNamedAssetSize(t, database, "observed-a", 40_000_000_000)
	seedNamedAssetSize(t, database, "observed-b", 10_000_000_000)
	seedNamedAssetSize(t, database, "decoy-thing", 80_000_000_000)
	seedObservedInputs(t, database, jobA, []string{"asset:observed-a"})
	seedObservedInputs(t, database, jobB, []string{"asset:observed-b"})
	seedObservedInputs(t, database, decoyJob, []string{"asset:decoy-thing"})

	jobARef := &db.Job{ID: jobA, Project: project, Command: "python train.py --model small"}
	jobBRef := &db.Job{ID: jobB, Project: project, Command: "python train.py --model large"}

	session := NewDiskEstimationSession(context.Background(), observed, nil)
	groups, err := session.EstimateGroupDisks([]InstanceGroup{{Jobs: []*db.Job{jobARef, jobBRef}}})
	if err != nil {
		t.Fatalf("session estimate: %v", err)
	}
	// 40GB + 10GB observed → ceil(50 * 1.5) = 75 input GB + 9 overhead = 84.
	// Leaking the decoy signature's 80GB asset would give 204; dropping
	// either observed input would fall to the 50GB floor.
	if groups[0].DiskGB != 84 {
		t.Fatalf("group DiskGB = %d, want 84 (both signatures' observed inputs merged, decoy excluded)", groups[0].DiskGB)
	}
	if groups[0].JobDiskGB[jobA] != 69 || groups[0].JobDiskGB[jobB] != 50 {
		t.Fatalf("JobDiskGB = %v, want job %d: 69 (40GB input) and job %d: 50 (10GB input under floor)",
			groups[0].JobDiskGB, jobA, jobB)
	}

	estimator := session.DiskEstimator()
	if got, err := estimator(InstanceGroup{Jobs: []*db.Job{jobARef, jobBRef}}); err != nil || got != 84 {
		t.Fatalf("estimator(derived merged candidate) = (%d, %v), want 84", got, err)
	}
	if got, err := estimator(InstanceGroup{Jobs: []*db.Job{jobARef}}); err != nil || got != 69 {
		t.Fatalf("estimator(single A) = (%d, %v), want 69", got, err)
	}
	if got, err := estimator(InstanceGroup{Jobs: []*db.Job{jobBRef}}); err != nil || got != 50 {
		t.Fatalf("estimator(single B) = (%d, %v), want 50", got, err)
	}

	// Six estimates ran against the same project. The uncached path scans
	// job_status once per signature per estimate (8 scans here); the session
	// scans once for the whole pass, reads history once per signature, and
	// reads payloads once per job ID.
	if got := counters.count(observedReadJobStatusScan); got != 1 {
		t.Fatalf("job_status project scans = %d, want 1 for the whole pass", got)
	}
	if got := counters.count(observedReadDiskHistoryScan); got != 2 {
		t.Fatalf("disk history scans = %d, want 2 (one per distinct signature)", got)
	}
	if got := counters.count(observedReadJobPayloads); got != 2 {
		t.Fatalf("job payload reads = %d, want 2 (one per job ID)", got)
	}
}

// The historical peak read is shared across the group estimate, the singleton
// estimates and derived candidate estimates, keyed by project+command. A
// signature with no history must stay "not found" inside a group that also
// holds a cached signature — reuse must not turn into a false "all jobs have
// history" verdict.
func TestDiskEstimationSession_SharesHistoryAcrossGroupSingletonsAndCandidates(t *testing.T) {
	database := db.SetupTestDB(t)
	observed, counters := newObservedReadHandle(t)

	const project = "llm-performance-models"
	addHistoricalDiskRecord(t, database, project, "bash scripts/collect_all.sh --skip-vllm", 47_607_521_280)
	addHistoricalDiskRecord(t, database, project, "uv run python scripts/calibrate_power.py --duration 10 --sweep", 47_607_513_088)

	// The uncached estimator is the oracle for the two-attempt group: each
	// attempt's own tree is charged on top of the largest peak.
	groupWant, _, _ := EstimateGroupDisk(context.Background(), llmPerfModelsTestGroup(), database, nil)
	if groupWant <= 60 {
		t.Fatalf("uncached group estimate = %d, want more than one attempt's 60GB", groupWant)
	}

	session := NewDiskEstimationSession(context.Background(), observed, nil)
	groups, err := session.EstimateGroupDisks([]InstanceGroup{llmPerfModelsTestGroup()})
	if err != nil {
		t.Fatalf("session estimate: %v", err)
	}
	if groups[0].DiskGB != groupWant {
		t.Fatalf("group DiskGB = %d, want %d (empirical history, same as the uncached estimator)", groups[0].DiskGB, groupWant)
	}
	if groups[0].JobDiskGB[222] != 60 || groups[0].JobDiskGB[223] != 60 {
		t.Fatalf("JobDiskGB = %v, want 60 for both singletons", groups[0].JobDiskGB)
	}

	estimator := session.DiskEstimator()
	if got, err := estimator(llmPerfModelsTestGroup()); err != nil || got != groupWant {
		t.Fatalf("estimator(derived merged candidate) = (%d, %v), want %d", got, err, groupWant)
	}
	singleA := InstanceGroup{Jobs: []*db.Job{{ID: 222, Project: project, Command: "bash scripts/collect_all.sh --skip-vllm"}}}
	singleB := InstanceGroup{Jobs: []*db.Job{{ID: 223, Project: project, Command: "uv run python scripts/calibrate_power.py --duration 10 --sweep"}}}
	if got, err := estimator(singleA); err != nil || got != 60 {
		t.Fatalf("estimator(single A) = (%d, %v), want 60", got, err)
	}
	if got, err := estimator(singleB); err != nil || got != 60 {
		t.Fatalf("estimator(single B) = (%d, %v), want 60", got, err)
	}

	// Candidate mixing a cached signature with one that has no history: the
	// floor wins, exactly like the uncached estimator.
	floored := InstanceGroup{Jobs: []*db.Job{
		{ID: 222, Project: project, Command: "bash scripts/collect_all.sh --skip-vllm"},
		{ID: 902, Project: project, Command: "python floored_eval.py", Metadata: &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskGB: 90}}},
	}}
	got, err := estimator(floored)
	if err != nil {
		t.Fatalf("estimator(floored candidate) error: %v", err)
	}
	want, _, _ := EstimateGroupDisk(context.Background(), floored, database, nil)
	if got != 90 {
		t.Fatalf("estimator(floored candidate) = %d, want 90 (missing history for one job, explicit floor wins)", got)
	}
	if got != want {
		t.Fatalf("session estimator = %d, uncached EstimateGroupDisk = %d; session diverged from the uncached estimator", got, want)
	}

	if got := counters.count(observedReadJobStatusScan); got != 1 {
		t.Fatalf("job_status project scans = %d, want 1 for the whole pass", got)
	}
	if got := counters.count(observedReadDiskHistoryScan); got != 3 {
		t.Fatalf("disk history scans = %d, want 3 (one per distinct signature)", got)
	}
	if got := counters.count(observedReadJobPayloads); got != 3 {
		t.Fatalf("job payload reads = %d, want 3 (one per job ID)", got)
	}
}

// Derived candidate shapes keep their group-specific image overhead, explicit
// floors and ceilings, and payload unions — even when every job in them was
// already estimated elsewhere in the pass.
func TestDiskEstimationSession_CandidateShapesKeepImageFloorCapAndPayloadUnion(t *testing.T) {
	database := db.SetupTestDB(t)
	observed, counters := newObservedReadHandle(t)

	const project = "shape-proj"
	baseID := seedSessionJob(t, database, project, "python bench.py")
	digest := strings.Repeat("b", 64)
	if err := db.InsertJobPayload(database, db.JobPayload{
		JobID: baseID, Name: "dataset", StoredPath: "payloads/" + digest,
		SizeBytes: 150_000_000_000, SHA256: digest, R2Key: "assets/" + digest,
	}); err != nil {
		t.Fatalf("insert payload: %v", err)
	}

	base := &db.Job{ID: baseID, Project: project, Command: "python bench.py"}
	floored := &db.Job{ID: 702, Project: project, Command: "python eval.py", Metadata: &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskGB: 200}}}
	capped := &db.Job{ID: 703, Project: project, Command: "python export.py", Metadata: &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskMaxGB: 55}}}

	session := NewDiskEstimationSession(context.Background(), observed, nil)
	groups, err := session.EstimateGroupDisks([]InstanceGroup{{Jobs: []*db.Job{base, floored}}})
	if err != nil {
		t.Fatalf("session estimate: %v", err)
	}
	// base's 150GB payload → 150 input GB + 9 overhead = 159; floored's
	// explicit 200GB floor wins for the group.
	if groups[0].DiskGB != 200 {
		t.Fatalf("group DiskGB = %d, want 200 (explicit floor above the payload union)", groups[0].DiskGB)
	}
	if groups[0].JobDiskGB[baseID] != 159 || groups[0].JobDiskGB[702] != 200 {
		t.Fatalf("JobDiskGB = %v, want %d: 159 and 702: 200", groups[0].JobDiskGB, baseID)
	}

	estimator := session.DiskEstimator()
	defaultImage := InstanceGroup{Jobs: []*db.Job{base}}
	pytorchImage := InstanceGroup{Image: "pytorch/pytorch:2.1.0-cuda12.1-cudnn8-runtime", Jobs: []*db.Job{base}}
	if got, err := estimator(defaultImage); err != nil || got != 159 {
		t.Fatalf("estimator(default image candidate) = (%d, %v), want 159", got, err)
	}
	if got, err := estimator(pytorchImage); err != nil || got != 165 {
		t.Fatalf("estimator(pytorch image candidate) = (%d, %v), want 165 (159 + 6 image overhead)", got, err)
	}
	if uncached, _, _ := EstimateGroupDisk(context.Background(), pytorchImage, database, nil); uncached != 165 {
		t.Fatalf("uncached EstimateGroupDisk(pytorch image) = %d, want 165; equality oracle is stale", uncached)
	}

	// The ceiling applies last: the capped job alone sits at the floor, and
	// base's payload union raises the derived group to 159 before the 55GB
	// ceiling cuts it back down.
	if got, err := estimator(InstanceGroup{Jobs: []*db.Job{capped}}); err != nil || got != DefaultMinDiskGB {
		t.Fatalf("estimator(capped job alone) = (%d, %v), want %d", got, err, DefaultMinDiskGB)
	}
	if got, err := estimator(InstanceGroup{Jobs: []*db.Job{base, capped}}); err != nil || got != 55 {
		t.Fatalf("estimator(base + capped) = (%d, %v), want 55 (payload union raised to 159, ceiling applied last)", got, err)
	}

	if got := counters.count(observedReadJobStatusScan); got != 1 {
		t.Fatalf("job_status project scans = %d, want 1 for the whole pass", got)
	}
	if got := counters.count(observedReadDiskHistoryScan); got != 3 {
		t.Fatalf("disk history scans = %d, want 3 (one per distinct signature)", got)
	}
	if got := counters.count(observedReadJobPayloads); got != 3 {
		t.Fatalf("job payload reads = %d, want 3 (one per job ID)", got)
	}
}

// A session never serves stale facts to a NEW pass: values written after a
// session cached its reads stay invisible to that session but are visible to
// a fresh one — for the history read and the observed-input read alike.
func TestDiskEstimationSession_NewSessionSeesChangedDBValues(t *testing.T) {
	database := db.SetupTestDB(t)

	const project = "change-proj"
	histJobID := seedSessionJob(t, database, project, "python train_a.py")
	if err := db.UpsertJobPhaseTimings(database, &db.JobPhaseTimings{
		JobID:         histJobID,
		DiskUsedBytes: int64Ptr(80_000_000_000),
	}); err != nil {
		t.Fatalf("seed phase timings: %v", err)
	}
	observedJobID := seedSessionJob(t, database, project, "python train_b.py")

	jobA := func() *db.Job { return &db.Job{ID: histJobID, Project: project, Command: "python train_a.py"} }
	jobB := func() *db.Job { return &db.Job{ID: observedJobID, Project: project, Command: "python train_b.py"} }

	session := NewDiskEstimationSession(context.Background(), database, nil)
	first, err := session.EstimateGroupDisks([]InstanceGroup{
		{Jobs: []*db.Job{jobA()}},
		{Jobs: []*db.Job{jobB()}},
	})
	if err != nil {
		t.Fatalf("first session estimate: %v", err)
	}
	// empirical(80GB) = ceil(80 * 1.15) + 5 = 97; B has no history → floor.
	if first[0].DiskGB != 97 || first[1].DiskGB != DefaultMinDiskGB {
		t.Fatalf("first pass = %d/%d, want 97/%d", first[0].DiskGB, first[1].DiskGB, DefaultMinDiskGB)
	}

	// Mutate both cached inputs: a bigger historical peak for A, and a
	// freshly observed input for B.
	if err := db.UpsertJobPhaseTimings(database, &db.JobPhaseTimings{
		JobID:         histJobID,
		DiskUsedBytes: int64Ptr(150_000_000_000),
	}); err != nil {
		t.Fatalf("update phase timings: %v", err)
	}
	seedNamedAssetSize(t, database, "late-thing", 30_000_000_000)
	seedObservedInputs(t, database, observedJobID, []string{"asset:late-thing"})

	// The same session keeps serving its pass-scoped values...
	stale, err := session.EstimateGroupDisks([]InstanceGroup{
		{Jobs: []*db.Job{jobA()}},
		{Jobs: []*db.Job{jobB()}},
	})
	if err != nil {
		t.Fatalf("same-session estimate: %v", err)
	}
	if stale[0].DiskGB != 97 || stale[1].DiskGB != DefaultMinDiskGB {
		t.Fatalf("same-session pass = %d/%d, want unchanged 97/%d", stale[0].DiskGB, stale[1].DiskGB, DefaultMinDiskGB)
	}

	// ...while a new session observes the changed database.
	fresh := NewDiskEstimationSession(context.Background(), database, nil)
	updated, err := fresh.EstimateGroupDisks([]InstanceGroup{
		{Jobs: []*db.Job{jobA()}},
		{Jobs: []*db.Job{jobB()}},
	})
	if err != nil {
		t.Fatalf("fresh session estimate: %v", err)
	}
	// empirical(150GB) = ceil(172.5) + 5 = 178; B gains ceil(30 * 1.5) + 9 = 54.
	if updated[0].DiskGB != 178 {
		t.Fatalf("fresh session disk for A = %d, want 178", updated[0].DiskGB)
	}
	if updated[1].DiskGB != 54 {
		t.Fatalf("fresh session disk for B = %d, want 54 (newly observed input counted)", updated[1].DiskGB)
	}
}

// Cancellation must not turn into a confident zero-sized result: the pass
// methods return the error and discard partial groups, and the
// error-carrying estimator callback retains the failure for Err instead of
// letting callers admit 0-sized groups silently.
func TestDiskEstimationSession_CancelledContextIsNotAZeroSizedSuccess(t *testing.T) {
	database := db.SetupTestDB(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cancelled := NewDiskEstimationSession(ctx, database, nil)

	groups, err := cancelled.EstimateGroupDisks([]InstanceGroup{{
		Jobs: []*db.Job{{ID: 1, Project: "cancel-proj", Command: "python train.py"}},
	}})
	if err == nil {
		t.Fatalf("cancelled session returned groups %+v instead of an error", groups)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if groups != nil {
		t.Fatalf("cancelled pass returned %+v, want no partial result", groups)
	}

	estimator := cancelled.DiskEstimator()
	if got, err := estimator(InstanceGroup{Jobs: []*db.Job{{ID: 1, Project: "cancel-proj", Command: "python train.py"}}}); got != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled estimator = (%d, %v), want (0, context.Canceled)", got, err)
	}
	if !errors.Is(cancelled.Err(), context.Canceled) {
		t.Fatalf("session.Err() = %v, want retained context.Canceled", cancelled.Err())
	}

	// Mid-pass cancellation behaves the same way: estimates taken before the
	// cancel stay valid, and every later read fails loudly instead of
	// producing a confident estimate.
	liveCtx, liveCancel := context.WithCancel(context.Background())
	defer liveCancel()
	live := NewDiskEstimationSession(liveCtx, database, nil)
	prepared, err := live.EstimateGroupDisks([]InstanceGroup{{
		Jobs: []*db.Job{{ID: 2, Project: "cancel-proj", Command: "python other.py"}},
	}})
	if err != nil || prepared[0].DiskGB < DefaultMinDiskGB {
		t.Fatalf("live estimate = (%+v, %v), want disk >= %d", prepared, err, DefaultMinDiskGB)
	}
	liveCancel()

	late, err := live.EstimateGroupDisks([]InstanceGroup{{
		Jobs: []*db.Job{{ID: 3, Project: "cancel-proj", Command: "python third.py"}},
	}})
	if err == nil || late != nil {
		t.Fatalf("post-cancel pass = (%+v, %v), want error and no partial groups", late, err)
	}
	if got, err := live.DiskEstimator()(InstanceGroup{Jobs: []*db.Job{{ID: 3, Project: "cancel-proj", Command: "python third.py"}}}); got != 0 || err == nil {
		t.Fatalf("post-cancel estimator = (%d, %v), want 0 with an error", got, err)
	}
	if live.Err() == nil {
		t.Fatal("post-cancel estimator error was not retained in Err()")
	}
}

// Anomalous telemetry stays surfaced through a session: the sample is still
// rejected (no inflated estimate), placement_reasons still record it exactly
// once, and a cached replay returns the identical anomaly set as an uncached
// estimate.
func TestDiskEstimationSession_PreservesTelemetryAnomalies(t *testing.T) {
	database := db.SetupTestDB(t)

	const project = "anomaly-proj"
	cmdA := "bash scripts/collect_all.sh --skip-vllm"
	cmdB := "uv run python scripts/calibrate_power.py --duration 10 --sweep"
	jobA := seedSessionJob(t, database, project, cmdA)
	jobB := seedSessionJob(t, database, project, cmdB)
	bogus := int64(231_107_044_835_328) // ~231 TB, real wj2301 sample
	addHistoricalDiskRecord(t, database, project, cmdA, bogus)
	addHistoricalDiskRecord(t, database, project, cmdB, bogus)

	group := InstanceGroup{Jobs: []*db.Job{
		{ID: jobA, Project: project, Command: cmdA},
		{ID: jobB, Project: project, Command: cmdB},
	}}

	session := NewDiskEstimationSession(context.Background(), database, nil)
	prepared, err := session.EstimateGroupDisks([]InstanceGroup{group})
	if err != nil {
		t.Fatalf("session estimate: %v", err)
	}
	if prepared[0].DiskGB != DefaultMinDiskGB {
		t.Fatalf("disk = %d, want %d (bogus history rejected, input-based floor stands)",
			prepared[0].DiskGB, DefaultMinDiskGB)
	}
	const summary = "skipped anomalous historical disk reading"
	for _, jobID := range []int64{jobA, jobB} {
		reasons, err := db.GetJobPlacementReasons(context.Background(), database, jobID)
		if err != nil {
			t.Fatalf("read placement reasons for job %d: %v", jobID, err)
		}
		if len(reasons) == 0 || !strings.Contains(reasons[0], summary) {
			t.Fatalf("placement reasons for job %d = %v, want anomaly summary prepended", jobID, reasons)
		}
	}

	// Replaying the same group through the session serves the anomalies from
	// the cache and must return exactly what an uncached estimate returns.
	diskCached, cachedAnomalies, err := session.EstimateGroupDisk(group)
	if err != nil {
		t.Fatalf("cached replay: %v", err)
	}
	diskUncached, uncachedAnomalies, _ := EstimateGroupDisk(context.Background(), group, database, nil)
	if diskCached != DefaultMinDiskGB || diskUncached != DefaultMinDiskGB {
		t.Fatalf("replay disks = %d/%d, want %d for both", diskCached, diskUncached, DefaultMinDiskGB)
	}
	if len(cachedAnomalies) != len(uncachedAnomalies) || len(cachedAnomalies) == 0 {
		t.Fatalf("anomaly sets differ: cached %d entries vs uncached %d entries",
			len(cachedAnomalies), len(uncachedAnomalies))
	}
	for i := range cachedAnomalies {
		if cachedAnomalies[i] != uncachedAnomalies[i] {
			t.Fatalf("anomaly %d = %+v, want %+v", i, cachedAnomalies[i], uncachedAnomalies[i])
		}
	}

	// A second pass over the same groups must not duplicate the summary in
	// placement_reasons.
	if _, err := session.EstimateGroupDisks([]InstanceGroup{group}); err != nil {
		t.Fatalf("second session pass: %v", err)
	}
	reasons, err := db.GetJobPlacementReasons(context.Background(), database, jobA)
	if err != nil {
		t.Fatalf("re-read placement reasons: %v", err)
	}
	if len(reasons) != 1 || !strings.Contains(reasons[0], summary) {
		t.Fatalf("placement reasons after replay = %v, want exactly the one anomaly summary", reasons)
	}
}

func TestDiskEstimationSession_DiscardsInterruptedObservedInputHistory(t *testing.T) {
	database := db.SetupTestDB(t)
	observed, counters := newObservedReadHandle(t)
	const project = "obs-proj"
	const command = "python train.py --model small"
	jobID := seedSessionJob(t, database, project, command)
	seedNamedAssetSize(t, database, "required-model", 40_000_000_000)
	seedObservedInputs(t, database, jobID, []string{"asset:required-model"})
	group := InstanceGroup{Jobs: []*db.Job{{ID: jobID, Project: project, Command: command}}}

	complete, err := NewDiskEstimationSession(t.Context(), observed, nil).EstimateGroupDisks([]InstanceGroup{group})
	if err != nil || complete[0].DiskGB != 69 {
		t.Fatalf("complete history estimate = (%+v, %v), want 69GB", complete, err)
	}
	counters.failObservedRows = true
	partial, err := NewDiskEstimationSession(t.Context(), observed, nil).EstimateGroupDisks([]InstanceGroup{group})
	if !errors.Is(err, io.ErrUnexpectedEOF) || partial != nil {
		t.Fatalf("interrupted history = (%+v, %v), want read error and no admissible groups", partial, err)
	}
}

func TestDiskEstimationSession_ScopesMalformedObservedInputsToSignature(t *testing.T) {
	database := db.SetupTestDB(t)
	const project = "malformed-observed-project"
	const command = "python train.py --model small"
	const unrelatedCommand = "python train.py --model unrelated-secret"
	jobID := seedSessionJob(t, database, project, command)
	unrelatedJobID := seedSessionJob(t, database, project, unrelatedCommand)
	seedNamedAssetSize(t, database, "required-model", 40_000_000_000)
	seedObservedInputs(t, database, jobID, []string{"asset:required-model"})
	seedObservedInputs(t, database, unrelatedJobID, []string{"asset:unrelated-model"})
	if _, err := database.Exec(`UPDATE job_attempts SET observed_inputs = ? WHERE job_id = ?`, "{malformed", unrelatedJobID); err != nil {
		t.Fatalf("corrupt unrelated observed inputs: %v", err)
	}

	group := InstanceGroup{Jobs: []*db.Job{{ID: jobID, Project: project, Command: command}}}
	got, err := NewDiskEstimationSession(t.Context(), database, nil).EstimateGroupDisks([]InstanceGroup{group})
	if err != nil || len(got) != 1 || got[0].DiskGB != 69 {
		t.Fatalf("estimate with unrelated malformed history = (%+v, %v), want 69GB", got, err)
	}

	if _, err := database.Exec(`UPDATE job_attempts SET observed_inputs = ? WHERE job_id = ?`, "{malformed", jobID); err != nil {
		t.Fatalf("corrupt matching observed inputs: %v", err)
	}
	got, err = NewDiskEstimationSession(t.Context(), database, nil).EstimateGroupDisks([]InstanceGroup{group})
	if err == nil || got != nil {
		t.Fatalf("estimate with matching malformed history = (%+v, %v), want error and no admissible groups", got, err)
	}
	if strings.Contains(err.Error(), command) || strings.Contains(err.Error(), "unrelated-secret") {
		t.Fatalf("malformed-history error exposed command text: %v", err)
	}
}

func TestDiskEstimationSession_DoesNotAdmitUnknownPayloadSize(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	session := NewDiskEstimationSession(t.Context(), database, nil)
	groups, err := session.EstimateGroupDisks([]InstanceGroup{{
		Jobs: []*db.Job{{ID: 1, Command: "true"}},
	}})
	if err == nil || groups != nil {
		t.Fatalf("unavailable payload sizes = (%+v, %v), want error and no admissible groups", groups, err)
	}
}
