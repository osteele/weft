package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2resolve"
)

// These regressions drive the real autopilot pass and the shared
// WaitForInvalidation policy as a sustained loop owning a real
// campaign.NeedsObserver. Only external transport is replaced: R2 object
// existence (r2resolve's documented seams, played by the test through
// channels), the rental planner's provider work, and relaunch. Nothing in
// the observer, the --needs filter, or the wait is stubbed.

// r2Probe is one HeadObject the observer's worker is blocked in. The test is
// the transport: it answers when it chooses, or never.
type r2Probe struct {
	key    string
	ctx    context.Context
	answer chan r2ProbeAnswer
}

type r2ProbeAnswer struct {
	exists bool
	err    error
}

type needsLoopFixture struct {
	t        *testing.T
	database *sql.DB
	observer *campaign.NeedsObserver
	probes   chan r2Probe
	planned  [][]int64
}

func newNeedsLoopFixture(t *testing.T, database *sql.DB, opts campaign.NeedsObserverOptions) *needsLoopFixture {
	t.Helper()
	cfgDir := t.TempDir()
	cfgPath := filepath.Join(cfgDir, "config.toml")
	if err := os.WriteFile(cfgPath, []byte(""), 0o600); err != nil {
		t.Fatal(err)
	}
	restoreConfig := config.SetConfigPathsForTesting(cfgPath, filepath.Join(cfgDir, "config.yaml"))
	t.Cleanup(restoreConfig)

	fx := &needsLoopFixture{t: t, database: database, probes: make(chan r2Probe)}

	// t.Cleanup runs LIFO. Teardown order: release unanswered probes, close
	// the observer (cancel and join its workers), restore the seams those
	// workers read, then the database (opened before this fixture) closes.
	testDone := make(chan struct{})
	prevExists, prevList := r2resolve.ObjectExistsFunc, r2resolve.ListObjectsFunc
	prevPlan, prevRelaunch, prevR2 := autoPilotBuildPlan, autoPilotRelaunch, autoPilotBuildR2Client
	t.Cleanup(func() {
		r2resolve.ObjectExistsFunc, r2resolve.ListObjectsFunc = prevExists, prevList
		autoPilotBuildPlan, autoPilotRelaunch, autoPilotBuildR2Client = prevPlan, prevRelaunch, prevR2
	})
	fx.observer = campaign.NewNeedsObserver(t.Context(), opts)
	t.Cleanup(fx.observer.Close)
	t.Cleanup(func() { close(testDone) })

	r2resolve.ObjectExistsFunc = func(ctx context.Context, _ r2resolve.Store, key string) (bool, error) {
		probe := r2Probe{key: key, ctx: ctx, answer: make(chan r2ProbeAnswer, 1)}
		// Deliberately ignores ctx throughout: a transport that does not
		// honor cancellation must not be able to stall planning or leak a
		// stale answer into a newer generation. The test decides when (and
		// whether) to answer, after inspecting probe.ctx.
		select {
		case fx.probes <- probe:
		case <-testDone:
			return false, errors.New("test ended")
		}
		select {
		case answer := <-probe.answer:
			return answer.exists, answer.err
		case <-testDone:
			return false, errors.New("test ended")
		}
	}
	r2resolve.ListObjectsFunc = func(context.Context, r2resolve.Lister, string) ([]r2.ObjectInfo, error) {
		return nil, nil
	}
	autoPilotBuildR2Client = func(*config.Config) (*r2.Client, error) {
		return &r2.Client{}, nil
	}
	autoPilotBuildPlan = func(_ context.Context, _ *sql.DB, _ *config.Config, unplaced []*db.Job, _ []campaign.InstanceCapacity) (campaign.AutoPlacementPlan, error) {
		ids := make([]int64, 0, len(unplaced))
		blocked := map[int64]string{}
		for _, job := range unplaced {
			ids = append(ids, job.ID)
			blocked[job.ID] = "no offers match (test market)"
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		fx.planned = append(fx.planned, ids)
		return campaign.AutoPlacementPlan{BlockedReasons: blocked}, nil
	}
	autoPilotRelaunch = func(_ context.Context, _ *sql.DB, _ *config.Config, _ int, _ map[int64]float64, scope []int64, _ string, _ bool, _ bool, _ campaign.NeedsSource) (*campaign.RelaunchResult, error) {
		t.Errorf("relaunch ran for %v; every planned job was blocked", scope)
		return &campaign.RelaunchResult{}, nil
	}
	return fx
}

// pass runs one real autopilot pass with the loop's observer and returns the
// job IDs the rental planner was given. It must return while R2 is blocked.
func (fx *needsLoopFixture) pass() []int64 {
	fx.t.Helper()
	before := len(fx.planned)
	done := make(chan error, 1)
	go func() {
		_, err := runGroupedAutoPilotPassForTest(fx.t, context.Background(), fx.database, nil,
			withNeedsSource(campaign.ObserveNeeds(fx.observer)))
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			fx.t.Fatalf("autopilot pass: %v", err)
		}
	case <-time.After(30 * time.Second):
		fx.t.Fatal("autopilot pass did not return while an R2 probe was blocked")
	}
	if len(fx.planned) == before {
		return nil
	}
	return fx.planned[len(fx.planned)-1]
}

// nextProbe returns the HeadObject the observer's worker is blocked in.
func (fx *needsLoopFixture) nextProbe() r2Probe {
	fx.t.Helper()
	select {
	case probe := <-fx.probes:
		return probe
	case <-time.After(30 * time.Second):
		fx.t.Fatal("no R2 probe started")
		return r2Probe{}
	}
}

// waitAfter is the loop's wait between passes: the real shared policy, with
// a change source that never reports a database change, so only the
// observer's Wake can end it. act runs while the wait is in progress.
func (fx *needsLoopFixture) waitAfter(act func()) WakeReason {
	fx.t.Helper()
	ctx, cancel := context.WithCancel(fx.t.Context())
	defer cancel()
	result := make(chan WakeReason, 1)
	go func() {
		_, reason := WaitForInvalidation(ctx, InvalidationOptions{
			Waiter: quietChangeSource{},
			ReadSnapshot: func(readCtx context.Context) (WakeSnapshot, error) {
				return ReadWakeSnapshot(readCtx, fx.database)
			},
			Wake: fx.observer.Wake(),
		})
		result <- reason
	}()
	act()
	select {
	case reason := <-result:
		return reason
	case <-time.After(30 * time.Second):
		fx.t.Fatal("loop wait did not end after the observation completed")
		return WakeDone
	}
}

func (fx *needsLoopFixture) assertNoWake() {
	fx.t.Helper()
	select {
	case <-fx.observer.Wake():
		fx.t.Fatal("observer woke the loop with nothing new to act on")
	default:
	}
}

// quietChangeSource never reports a database change; it waits until its
// context ends.
type quietChangeSource struct{}

func (quietChangeSource) Wait(ctx context.Context, _ time.Duration) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}

func recordUnplacedRentalJob(t *testing.T, database *sql.DB, command string) int64 {
	t.Helper()
	id, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), command, command, "")
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// completeWithReadyPublication finishes the producer's current attempt and
// records that attempt's agent publication report declaring out/model.pt
// ready, returning the exact payload key the consumer must stage.
func completeWithReadyPublication(t *testing.T, database *sql.DB, producerID int64) string {
	t.Helper()
	exitCode := 0
	if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	producer, err := db.GetJobByID(database, producerID)
	if err != nil || producer == nil || producer.LatestRunID == nil {
		t.Fatalf("producer %d: %+v, %v", producerID, producer, err)
	}
	runID := *producer.LatestRunID
	key := r2keys.JobAttemptOutputsPrefix(producerID, runID) + "out/model.pt"
	if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
		AttemptID: runID, JobID: producerID, Sequence: 1, ObservedAt: time.Now().Unix(),
		ExecutionState:         db.PublicationExecutionComplete,
		RequiredArtifactsState: db.PublicationStateReady,
		DrainState:             db.PublicationStateReady,
		Artifacts: []db.AttemptPublicationArtifact{{
			Name: "model", Path: "out/model.pt", State: db.PublicationStateReady, PayloadKey: key,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	return key
}

func retryProducerWithReadyPublication(t *testing.T, database *sql.DB, producerID int64) string {
	t.Helper()
	if _, err := db.CreateAttempt(database, producerID, "", nil, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	return completeWithReadyPublication(t, database, producerID)
}

func assertConsumerUnfailedAndUnplaced(t *testing.T, database *sql.DB, consumerID int64) {
	t.Helper()
	job, err := db.GetJobByID(database, consumerID)
	if err != nil || job == nil {
		t.Fatalf("consumer %d: %v", consumerID, err)
	}
	if job.Status != db.StatusQueued || job.FailureReason != "" || job.LaunchID != nil {
		t.Fatalf("consumer = status %q failure %q launch %v; want queued, unfailed, unplaced",
			job.Status, job.FailureReason, job.LaunchID)
	}
}

func assertPlanned(t *testing.T, got []int64, want ...int64) {
	t.Helper()
	sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("rental planner candidates = %v, want %v", got, want)
	}
}

// A blocked R2 HeadObject must not hold the autopilot loop: the healthy
// sibling keeps reaching the planner on every pass while the consumer waits
// with no write. A completed observation wakes the loop through the shared
// wait and the next pass admits the consumer. When the producer's
// authoritative attempt changes while an observation is in flight (and the
// transport ignores cancellation), the superseded answer is discarded rather
// than admitting the consumer under the successor generation; only the
// successor's own exact observation — here, a confirmed missing payload —
// decides, and the existing dependency_failed policy applies to it alone.
func TestNeedsObserverLoopKeepsPlanningWhileR2BlocksAndDiscardsObsoleteGenerations(t *testing.T) {
	database := db.SetupTestDB(t)
	fx := newNeedsLoopFixture(t, database, campaign.NeedsObserverOptions{MaxInFlight: 1, ItemTimeout: time.Hour})

	producerID := recordUnplacedRentalJob(t, database, "python produce.py")
	consumerID := recordUnplacedRentalJob(t, database, "python consume.py")
	siblingID := recordUnplacedRentalJob(t, database, "python sibling.py")
	if err := db.SetJobNeeds(database, consumerID, []string{fmt.Sprintf("out/model.pt:%d", producerID)}); err != nil {
		t.Fatal(err)
	}
	firstKey := retryProducerWithReadyPublication(t, database, producerID)

	// Pass 1: the observation starts and blocks in HeadObject; the pass
	// returns and the sibling is planned.
	assertPlanned(t, fx.pass(), siblingID)
	first := fx.nextProbe()
	if first.key != firstKey {
		t.Fatalf("probed %q, want the producer's exact attempt key %q", first.key, firstKey)
	}
	assertConsumerUnfailedAndUnplaced(t, database, consumerID)

	// Pass 2, still blocked: the sibling advances again, no second request
	// for the same generation, no wake.
	assertPlanned(t, fx.pass(), siblingID)
	fx.assertNoWake()

	// The blocked probe answers: the loop's wait ends on the observer.
	if reason := fx.waitAfter(func() { first.answer <- r2ProbeAnswer{exists: true} }); reason != WakeAction {
		t.Fatalf("wait ended with %q, want %q from the completed observation", reason, WakeAction)
	}

	// Pass 3 applies the verified publication of the current generation.
	assertPlanned(t, fx.pass(), consumerID, siblingID)
	assertConsumerUnfailedAndUnplaced(t, database, consumerID)

	// The producer is retried and its new attempt publishes: a new
	// generation. The earlier ready answer no longer admits the consumer.
	secondKey := retryProducerWithReadyPublication(t, database, producerID)
	assertPlanned(t, fx.pass(), siblingID)
	second := fx.nextProbe()
	if second.key != secondKey || secondKey == firstKey {
		t.Fatalf("probed %q, want the retried attempt's key %q (not %q)", second.key, secondKey, firstKey)
	}

	// Retried again while that probe is stuck: the in-flight observation is
	// obsolete. Its worker still holds the only slot, so the successor
	// cannot start yet — and planning is unaffected.
	thirdKey := retryProducerWithReadyPublication(t, database, producerID)
	assertPlanned(t, fx.pass(), siblingID)
	if second.ctx.Err() == nil {
		t.Fatal("the superseded observation was not canceled")
	}

	// The stuck transport finally answers "present" for the superseded
	// attempt. That answer is discarded; the freed slot wakes the loop so
	// the successor can be observed.
	if reason := fx.waitAfter(func() { second.answer <- r2ProbeAnswer{exists: true} }); reason != WakeAction {
		t.Fatalf("wait ended with %q, want %q once capacity freed", reason, WakeAction)
	}
	assertPlanned(t, fx.pass(), siblingID)
	assertConsumerUnfailedAndUnplaced(t, database, consumerID)
	third := fx.nextProbe()
	if third.key != thirdKey {
		t.Fatalf("probed %q, want the current attempt's key %q", third.key, thirdKey)
	}

	// The current generation's payload is confirmed absent.
	if reason := fx.waitAfter(func() { third.answer <- r2ProbeAnswer{exists: false} }); reason != WakeAction {
		t.Fatalf("wait ended with %q, want %q from the confirmed failure", reason, WakeAction)
	}
	assertPlanned(t, fx.pass(), siblingID)
	consumer, err := db.GetJobByID(database, consumerID)
	if err != nil || consumer == nil {
		t.Fatal(err)
	}
	if consumer.Status != db.StatusFailed || consumer.FailureReason != db.FailureReasonDependencyFailed {
		t.Fatalf("consumer = status %q failure %q; want %q/%q from the current generation's missing payload",
			consumer.Status, consumer.FailureReason, db.StatusFailed, db.FailureReasonDependencyFailed)
	}
	sibling, err := db.GetJobByID(database, siblingID)
	if err != nil || sibling == nil || sibling.Status != db.StatusQueued || sibling.FailureReason != "" {
		t.Fatalf("sibling = %+v, %v; want untouched by the consumer's dependency failure", sibling, err)
	}

	// Settled: nothing left to observe and nothing to wake for.
	assertPlanned(t, fx.pass(), siblingID)
	fx.assertNoWake()
}

// An observation cut off by its bound proves nothing, even when the
// transport reports "absent" as its context expires: the consumer stays
// waitable and is never failed. Shutting the owner down cancels and joins an
// in-flight observation, discards its answer, and leaves later passes
// planning healthy work without starting new observations.
func TestNeedsObserverLoopTimeoutAndShutdownNeverConfirmAbsence(t *testing.T) {
	database := db.SetupTestDB(t)
	// The bound must outlast the worker's database reads before its probe;
	// the test then waits on the probe's own context, not on a clock.
	fx := newNeedsLoopFixture(t, database, campaign.NeedsObserverOptions{MaxInFlight: 1, ItemTimeout: time.Second})

	firstProducer := recordUnplacedRentalJob(t, database, "python produce-a.py")
	secondProducer := recordUnplacedRentalJob(t, database, "python produce-b.py")
	firstConsumer := recordUnplacedRentalJob(t, database, "python consume-a.py")
	secondConsumer := recordUnplacedRentalJob(t, database, "python consume-b.py")
	siblingID := recordUnplacedRentalJob(t, database, "python sibling.py")
	if err := db.SetJobNeeds(database, firstConsumer, []string{fmt.Sprintf("out/model.pt:%d", firstProducer)}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobNeeds(database, secondConsumer, []string{fmt.Sprintf("out/model.pt:%d", secondProducer)}); err != nil {
		t.Fatal(err)
	}
	firstKey := retryProducerWithReadyPublication(t, database, firstProducer)
	secondKey := retryProducerWithReadyPublication(t, database, secondProducer)

	// Pass 1: one slot. The first consumer's observation starts; the second
	// is refused for capacity.
	assertPlanned(t, fx.pass(), siblingID)
	timedOut := fx.nextProbe()
	if timedOut.key != firstKey {
		t.Fatalf("probed %q, want %q", timedOut.key, firstKey)
	}

	// The transport reports absence only once the observation's own bound
	// has expired. The freed slot wakes the loop.
	reason := fx.waitAfter(func() {
		<-timedOut.ctx.Done()
		if !errors.Is(timedOut.ctx.Err(), context.DeadlineExceeded) {
			t.Errorf("probe context ended with %v, want its deadline", timedOut.ctx.Err())
		}
		timedOut.answer <- r2ProbeAnswer{exists: false}
	})
	if reason != WakeAction {
		t.Fatalf("wait ended with %q, want %q once capacity freed", reason, WakeAction)
	}

	// Pass 2: the timed-out answer is unknown, not missing.
	assertPlanned(t, fx.pass(), siblingID)
	assertConsumerUnfailedAndUnplaced(t, database, firstConsumer)
	assertConsumerUnfailedAndUnplaced(t, database, secondConsumer)
	inFlight := fx.nextProbe()
	if inFlight.key != secondKey {
		t.Fatalf("probed %q, want the never-observed consumer's key %q first", inFlight.key, secondKey)
	}

	// Shutdown while that probe is outstanding: Close returns only after
	// the worker has exited, which needs the transport to answer.
	closed := make(chan struct{})
	go func() {
		fx.observer.Close()
		close(closed)
	}()
	<-inFlight.ctx.Done()
	inFlight.answer <- r2ProbeAnswer{exists: false}
	select {
	case <-closed:
	case <-time.After(30 * time.Second):
		t.Fatal("observer Close did not join its in-flight observation")
	}
	fx.assertNoWake()

	// After shutdown nothing is observed and nothing is failed; healthy work
	// still plans.
	assertPlanned(t, fx.pass(), siblingID)
	select {
	case probe := <-fx.probes:
		t.Fatalf("closed observer started an R2 probe for %q", probe.key)
	default:
	}
	assertConsumerUnfailedAndUnplaced(t, database, firstConsumer)
	assertConsumerUnfailedAndUnplaced(t, database, secondConsumer)
}

func TestNeedsObserverSupersessionKeepsOneWorkerPerConsumer(t *testing.T) {
	database := db.SetupTestDB(t)
	fx := newNeedsLoopFixture(t, database, campaign.NeedsObserverOptions{MaxInFlight: 2, ItemTimeout: time.Hour})
	producer := recordUnplacedRentalJob(t, database, "produce")
	consumer := recordUnplacedRentalJob(t, database, "consume")
	if err := db.SetJobNeeds(database, consumer, []string{fmt.Sprintf("out/model.pt:%d", producer)}); err != nil {
		t.Fatal(err)
	}
	retryProducerWithReadyPublication(t, database, producer)
	assertPlanned(t, fx.pass())
	stuck := fx.nextProbe()

	// Cancellation must retain the old worker's consumer slot until the
	// transport returns. The other global slot belongs to a different consumer,
	// not a second observation of this consumer's replacement generation.
	retryProducerWithReadyPublication(t, database, producer)
	otherProducer := recordUnplacedRentalJob(t, database, "other producer")
	otherConsumer := recordUnplacedRentalJob(t, database, "other consumer")
	otherKey := retryProducerWithReadyPublication(t, database, otherProducer)
	if err := db.SetJobNeeds(database, otherConsumer, []string{fmt.Sprintf("out/model.pt:%d", otherProducer)}); err != nil {
		t.Fatal(err)
	}
	assertPlanned(t, fx.pass())
	probe := fx.nextProbe()
	if probe.key != otherKey {
		t.Fatalf("replacement consumer occupied two observer slots: probed %q, want unrelated %q", probe.key, otherKey)
	}
	if stuck.ctx.Err() == nil {
		t.Fatal("superseded worker was not canceled")
	}
}

func TestAutopilotNeedsDeferralReasonAndChangeOnlyLog(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "deferred consumer", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{"asset:pending"}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID = %v, %v", job, err)
	}

	previousFilter := autoPilotFilterRentalNeedsReady
	reason := "rental needs admission unknown: observer timed out"
	autoPilotFilterRentalNeedsReady = func(_ context.Context, _ *sql.DB, _ *r2.Client, _ campaign.NeedsSource, jobs []*db.Job) ([]*db.Job, []*db.Job, map[int64]string) {
		return nil, jobs, map[int64]string{jobID: reason}
	}
	t.Cleanup(func() { autoPilotFilterRentalNeedsReady = previousFilter })

	needsDeferralState.Lock()
	oldReason, hadReason := needsDeferralState.reasons[jobID]
	delete(needsDeferralState.reasons, jobID)
	needsDeferralState.Unlock()
	t.Cleanup(func() {
		needsDeferralState.Lock()
		defer needsDeferralState.Unlock()
		if hadReason {
			needsDeferralState.reasons[jobID] = oldReason
		} else {
			delete(needsDeferralState.reasons, jobID)
		}
	})
	logPath := filepath.Join(t.TempDir(), "operations.jsonl")
	if err := oplog.Init(logPath, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = oplog.Close() })

	for pass := 0; pass < 2; pass++ {
		result, err := runGroupedAutoPilotPassForTest(t, context.Background(), database, []*db.Job{job})
		if err != nil {
			t.Fatalf("pass %d: %v", pass+1, err)
		}
		if got := result.BlockedReasons[jobID]; got != reason {
			t.Fatalf("pass %d blocked reason = %q", pass+1, got)
		}
	}
	reason = "rental needs admission unknown: observer still unavailable"
	result, err := runGroupedAutoPilotPassForTest(t, context.Background(), database, []*db.Job{job})
	if err != nil {
		t.Fatalf("changed-state pass: %v", err)
	}
	if got := result.BlockedReasons[jobID]; got != reason {
		t.Fatalf("changed-state blocked reason = %q", got)
	}
	if err := oplog.Sync(); err != nil {
		t.Fatal(err)
	}
	entries, err := oplog.ReadEntries(logPath)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, entry := range entries {
		if entry.Operation == "auto_pilot.needs_deferred" && entry.JobID == jobID {
			count++
		}
	}
	if count != 2 {
		t.Fatalf("needs deferral oplog count = %d, want one event per distinct state; entries=%+v", count, entries)
	}
}
