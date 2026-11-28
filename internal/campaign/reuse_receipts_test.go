package campaign

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	weftsync "github.com/osteele/weft/internal/sync"
)

// memGraceStore is the R2 boundary for the control plane: an in-memory
// object store. Submission (through putGraceJobPayload) and reconciliation
// both talk to it, so the tests exercise the real request/ack protocol.
type memGraceStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func newMemGraceStore() *memGraceStore { return &memGraceStore{objects: map[string][]byte{}} }

func (s *memGraceStore) PutObject(_ context.Context, key string, body io.Reader, _ string) error {
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = data
	return nil
}

func (s *memGraceStore) GetObject(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[key]
	if !ok {
		return nil, controlplane.ErrControlObjectNotFound
	}
	return bytes.Clone(data), nil
}

func (s *memGraceStore) DeleteObject(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.objects, key)
	return nil
}

func (s *memGraceStore) has(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objects[key]
	return ok
}

func (s *memGraceStore) putRaw(key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = data
}

// agentDecides writes the receiver's acknowledgment and consumes the request
// the way the native agent does (ack first, then delete).
func (s *memGraceStore) agentDecides(t *testing.T, instanceID int64, ack controlplane.GraceCommandAck) {
	t.Helper()
	data, err := json.Marshal(ack)
	if err != nil {
		t.Fatal(err)
	}
	s.putRaw(controlplane.GraceCommandAckKey(instanceID, ack.RequestID), data)
	_ = s.DeleteObject(context.Background(), controlplane.GraceJobRequest(instanceID, ack.RequestID))
}

type reuseReceiptFixture struct {
	database   *sql.DB
	store      *memGraceStore
	instanceID int64
	jobID      int64
	attemptID  int64
	requestID  string
}

// submitRunningReuse claims one job on a running instance through the real
// ordinary reuse submit path. Only the R2 write is redirected to store.
func submitRunningReuse(t *testing.T, publicationErrors ...error) reuseReceiptFixture {
	t.Helper()
	database := db.SetupTestDB(t)
	store := newMemGraceStore()
	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "python train.py", "queued", "")
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	prevUpload, prevPut := uploadSourceToR2, putGraceJobPayload
	t.Cleanup(func() { uploadSourceToR2, putGraceJobPayload = prevUpload, prevPut })
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, "sources/test.tar.gz"), nil
	}
	putGraceJobPayload = func(ctx context.Context, _ controlplane.GraceStore, instanceID int64, requestID string, payload controlplane.GraceJobsRequest) error {
		if err := controlplane.PutGraceJobPayload(ctx, store, instanceID, requestID, payload); err != nil {
			return err
		}
		if len(publicationErrors) > 0 {
			return publicationErrors[0]
		}
		return nil
	}

	result, err := SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{job})
	if len(publicationErrors) > 0 {
		if !errors.Is(err, publicationErrors[0]) || len(result.SubmittedJobIDs) != 0 {
			t.Fatalf("uncertain publication must surface its error without claiming submission: %+v (%v)", result, err)
		}
	} else if err != nil || len(result.SubmittedJobIDs) != 1 {
		t.Fatalf("SubmitJobsToInstance = %+v (%v)", result, err)
	}
	if result.ReceiptConfirmed || result.PendingRequestID == "" {
		t.Fatalf("submit result = %+v, want one claim with a pending (unconfirmed) receipt", result)
	}
	if !store.has(controlplane.GraceJobRequest(instanceID, result.PendingRequestID)) {
		t.Fatal("jobs request was not published under its bound request id")
	}
	claimed, err := db.GetJobByID(database, jobID)
	if err != nil || claimed.LatestRunID == nil {
		t.Fatalf("claimed job = %+v (%v)", claimed, err)
	}
	return reuseReceiptFixture{
		database: database, store: store, instanceID: instanceID, jobID: jobID,
		attemptID: *claimed.LatestRunID, requestID: result.PendingRequestID,
	}
}

func (f reuseReceiptFixture) pending(t *testing.T) []db.PendingReuseJobsRequest {
	t.Helper()
	pending, err := db.ListPendingReuseJobsRequests(f.database)
	if err != nil {
		t.Fatal(err)
	}
	return pending
}

func (f reuseReceiptFixture) requireClaimRetained(t *testing.T) {
	t.Helper()
	job, err := db.GetJobByID(f.database, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LaunchID == nil || *job.LaunchID != f.instanceID || job.LatestRunID == nil || *job.LatestRunID != f.attemptID {
		t.Fatalf("claim changed: launch=%v run=%v, want launch %d run %d", job.LaunchID, job.LatestRunID, f.instanceID, f.attemptID)
	}
	if p := f.pending(t); len(p) != 1 || p[0].RequestID != f.requestID {
		t.Fatalf("binding = %+v, want request %s still pending", p, f.requestID)
	}
}

func (f reuseReceiptFixture) openAttemptsOnLaunch(t *testing.T) int {
	t.Helper()
	var n int
	if err := f.database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE launch_id = ? AND end_time IS NULL`, f.instanceID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f reuseReceiptFixture) requireRolledBackNeutral(t *testing.T) {
	t.Helper()
	job, err := db.GetJobByID(f.database, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LaunchID != nil || job.Status != db.StatusQueued {
		t.Fatalf("job after rejection: launch=%v status=%q, want back in the unplaced queue", job.LaunchID, job.Status)
	}
	if n := f.openAttemptsOnLaunch(t); n != 0 {
		t.Fatalf("%d open attempt(s) still claim the rejecting instance", n)
	}
	var reason string
	var start sql.NullInt64
	if err := f.database.QueryRow(`SELECT COALESCE(abandoned_reason, ''), start_time FROM job_attempts WHERE id = ?`, f.attemptID).Scan(&reason, &start); err != nil {
		t.Fatal(err)
	}
	if reason != db.AttemptAbandonedReuseDestinationRejected || start.Valid {
		t.Fatalf("rejected attempt reason=%q start=%v, want neutral never-started rejection", reason, start)
	}
	if p := f.pending(t); len(p) != 0 {
		t.Fatalf("binding survived its decision: %+v", p)
	}
}

func (f reuseReceiptFixture) eventCount(t *testing.T, kind string) int {
	t.Helper()
	var n int
	if err := f.database.QueryRow(`SELECT COUNT(*) FROM lifecycle_events WHERE event_kind = ? AND job_id = ?`, kind, f.jobID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f reuseReceiptFixture) submitFailedEvents(t *testing.T) int {
	t.Helper()
	return f.eventCount(t, db.EventReuseSubmitFailed)
}

// A receiver rejection returns never-started claims to the queue and feeds
// reuse backoff once. The R2 decision remains available after the controller
// settles its pending binding.
func TestReconcileReuseNackRollsBackNeverStartedClaim(t *testing.T) {
	f := submitRunningReuse(t)
	f.store.agentDecides(t, f.instanceID, controlplane.GraceCommandAck{
		RequestID: f.requestID, Kind: controlplane.GraceCommandJobs, Accepted: false,
		Message: "failed to apply sources: source dir /workspace/llm-performance-models is in use by running job 18692",
	})

	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)

	f.requireRolledBackNeutral(t)
	if n := f.submitFailedEvents(t); n != 1 {
		t.Fatalf("reuse.submit_failed events = %d, want 1 (existing backoff, no new policy)", n)
	}
	if !f.store.has(controlplane.GraceCommandAckKey(f.instanceID, f.requestID)) {
		t.Fatal("controller erased the receiver's durable rejection decision")
	}
	// A second pass has nothing left to apply and changes nothing.
	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
	if n := f.submitFailedEvents(t); n != 1 {
		t.Fatalf("reuse.submit_failed events after replay = %d, want 1", n)
	}
}

// Missing, unreadable and unrelated acknowledgments are unknown: nothing is
// rolled back, the binding stays, and the claim blocks a second launch of the
// same job elsewhere.
func TestReconcileReuseUnknownReceiptKeepsClaimAndBlocksDuplicate(t *testing.T) {
	f := submitRunningReuse(t)
	ackKey := controlplane.GraceCommandAckKey(f.instanceID, f.requestID)

	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
	f.requireClaimRetained(t)

	f.store.putRaw(ackKey, []byte("{not json"))
	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
	f.requireClaimRetained(t)
	if !f.store.has(ackKey) {
		t.Fatal("unreadable acknowledgment was consumed as if it were evidence")
	}

	for _, unrelated := range []controlplane.GraceCommandAck{
		{RequestID: f.requestID, Kind: controlplane.GraceCommandCancelAttempts, Accepted: false},
		{RequestID: "other-request", Kind: controlplane.GraceCommandJobs, Accepted: false},
	} {
		data, _ := json.Marshal(unrelated)
		f.store.putRaw(ackKey, data)
		ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
		f.requireClaimRetained(t)
	}
	if n := f.submitFailedEvents(t); n != 0 {
		t.Fatalf("unknown receipt produced %d failure event(s)", n)
	}
	if n := f.eventCount(t, db.EventReuseSubmitOK); n != 0 {
		t.Fatalf("unknown receipt recorded %d success event(s)", n)
	}

	// The unknown claim is still held, so the same job cannot be launched a
	// second time on another instance.
	other, err := db.CreateLaunch(f.database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090"})
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(f.database, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := SubmitJobsToInstance(context.Background(), f.database, nil, other, []*db.Job{job}); err == nil {
		t.Fatal("job with an unknown receipt was submitted to a second instance")
	}
	f.requireClaimRetained(t)
}

func TestReconcileReusePositiveAckConfirmsReceipt(t *testing.T) {
	f := submitRunningReuse(t)
	ack := controlplane.GraceCommandAck{
		RequestID: f.requestID, Kind: controlplane.GraceCommandJobs, Accepted: true, Message: "received",
	}
	data, err := json.Marshal(ack)
	if err != nil {
		t.Fatal(err)
	}
	f.store.putRaw(controlplane.GraceCommandAckKey(f.instanceID, f.requestID), data)
	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)

	job, err := db.GetJobByID(f.database, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LaunchID == nil || *job.LaunchID != f.instanceID {
		t.Fatalf("accepted claim lost: launch %v", job.LaunchID)
	}
	if p := f.pending(t); len(p) != 0 {
		t.Fatalf("binding survived the positive ack: %+v", p)
	}
	if !f.store.has(controlplane.GraceCommandAckKey(f.instanceID, f.requestID)) {
		t.Fatal("controller erased the receiver's durable admission decision")
	}
	if !f.store.has(controlplane.GraceJobRequest(f.instanceID, f.requestID)) {
		t.Fatal("controller changed the request whose receiver-side deletion was unconfirmed")
	}
	if n := f.eventCount(t, db.EventReuseSubmitOK); n != 1 {
		t.Fatalf("reuse.submit_ok events = %d, want 1 once the destination admitted the claim", n)
	}
}

// A recorded command start proves admission even when the ack was lost.
func TestReconcileReuseStartedAttemptSettlesWithoutAck(t *testing.T) {
	f := submitRunningReuse(t)
	if _, err := f.database.Exec(`UPDATE job_attempts SET start_time = ? WHERE id = ?`, time.Now().Unix(), f.attemptID); err != nil {
		t.Fatal(err)
	}
	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
	if p := f.pending(t); len(p) != 0 {
		t.Fatalf("binding survived start evidence: %+v", p)
	}
	var reason string
	if err := f.database.QueryRow(`SELECT COALESCE(abandoned_reason, '') FROM job_attempts WHERE id = ?`, f.attemptID).Scan(&reason); err != nil {
		t.Fatal(err)
	}
	if reason != "" {
		t.Fatalf("started attempt was marked %q", reason)
	}
}

// A terminal launch observation is not evidence that its agent stopped or
// rejected a request. Neither queue presence nor absence may release a claim.
func TestReconcileReuseTerminalStatusCannotAuthorizeWithdrawal(t *testing.T) {
	for _, consumed := range []bool{false, true} {
		name := "request_present"
		if consumed {
			name = "request_absent"
		}
		t.Run(name, func(t *testing.T) {
			f := submitRunningReuse(t)
			requestKey := controlplane.GraceJobRequest(f.instanceID, f.requestID)
			if consumed {
				if err := f.store.DeleteObject(context.Background(), requestKey); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.UpdateLaunchStatus(f.database, f.instanceID, db.LaunchStatusCompleted, db.TerminationReasonCompleted); err != nil {
				t.Fatal(err)
			}
			ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
			f.requireClaimRetained(t)
			if f.store.has(requestKey) == consumed {
				t.Fatal("controller changed an undecided receiver request")
			}
			if f.store.has(controlplane.GraceCommandAckKey(f.instanceID, f.requestID)) {
				t.Fatal("controller fabricated a receiver acknowledgment")
			}
			if f.submitFailedEvents(t) != 0 {
				t.Fatal("unknown receipt was recorded as rejection")
			}
		})
	}
}

func TestReconcileReusePublicationResponseLossRetainsDeliveryUntilReceiverDecides(t *testing.T) {
	f := submitRunningReuse(t, context.DeadlineExceeded)
	f.requireClaimRetained(t)
	if !f.store.has(controlplane.GraceJobRequest(f.instanceID, f.requestID)) {
		t.Fatal("ambiguous publication removed a request the receiver may have read")
	}
	f.store.agentDecides(t, f.instanceID, controlplane.GraceCommandAck{
		RequestID: f.requestID, Kind: controlplane.GraceCommandJobs, Accepted: true,
	})
	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
	if pending := f.pending(t); len(pending) != 0 {
		t.Fatalf("late receiver acceptance did not settle its binding: %+v", pending)
	}
	if f.submitFailedEvents(t) != 0 || f.eventCount(t, db.EventReuseSubmitOK) != 1 {
		t.Fatal("response loss was misclassified instead of settled by receiver acceptance")
	}
}

func TestReconcileReuseMalformedBindingDoesNotStarveReceiverDecisions(t *testing.T) {
	f := submitRunningReuse(t)
	if _, err := f.database.Exec(
		`INSERT INTO deferred_operations (host, operation, job_id, payload, created_at) VALUES ('', ?, ?, '{', ?)`,
		db.OpAwaitReuseJobsAck, f.jobID, time.Now().Unix(),
	); err != nil {
		t.Fatal(err)
	}
	pending, err := db.ListPendingReuseJobsRequests(f.database)
	if err == nil || len(pending) != 1 || pending[0].RequestID != f.requestID {
		t.Fatalf("corruption must be reported without hiding the healthy request: %+v (%v)", pending, err)
	}
	f.store.agentDecides(t, f.instanceID, controlplane.GraceCommandAck{
		RequestID: f.requestID, Kind: controlplane.GraceCommandJobs, Accepted: true,
	})
	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
	pending, err = db.ListPendingReuseJobsRequests(f.database)
	if err == nil || len(pending) != 0 {
		t.Fatalf("healthy receipt was not settled alongside retained corruption: %+v (%v)", pending, err)
	}
	var retained int
	if err := f.database.QueryRow(
		`SELECT COUNT(*) FROM deferred_operations WHERE operation = ? AND payload = '{'`,
		db.OpAwaitReuseJobsAck,
	).Scan(&retained); err != nil {
		t.Fatal(err)
	}
	if retained != 1 || f.eventCount(t, db.EventReuseSubmitOK) != 1 || f.submitFailedEvents(t) != 0 {
		t.Fatal("healthy admission did not settle independently of the retained invalid binding")
	}
}
