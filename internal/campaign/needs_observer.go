package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/cloudneeds"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/runner"
	"github.com/osteele/weft/internal/sysload"
)

// NeedsSource selects how rental planning learns whether a --needs
// consumer's producer publication is ready. See FilterRentalNeedsReady.
type NeedsSource struct {
	observer *NeedsObserver
	await    bool
}

// ObserveNeeds plans from observations made by a NeedsObserver that the
// caller's sustained loop owns. A nil observer observes nothing.
func ObserveNeeds(observer *NeedsObserver) NeedsSource {
	return NeedsSource{observer: observer}
}

// AwaitNeeds classifies --needs readiness inline, under the caller's
// context. Only one-shot manual operations that are prepared to wait on R2
// for their own answer use it; a sustained planning loop never does.
func AwaitNeeds() NeedsSource {
	return NeedsSource{await: true}
}

func (s NeedsSource) admit(ctx context.Context, database *sql.DB, client *r2.Client, original *db.Job) (needsAdmission, error, error) {
	switch {
	case s.await:
		return admitJobCloudNeeds(ctx, database, client, original)
	case s.observer != nil:
		return s.observer.admit(ctx, database, client, original)
	default:
		job, decision, reason, decided := currentNeedsConsumer(database, original)
		if decided {
			return decision, reason, nil
		}
		return needsDeferred, fmt.Errorf("job %s dependency readiness is not observed by this caller", ids.FormatJobID(job.ID)), nil
	}
}

const (
	// DefaultNeedsObserverInFlight bounds concurrent R2 observations.
	DefaultNeedsObserverInFlight = 4
	// DefaultNeedsObservationTimeout bounds one consumer's observation. The
	// resolver's own probes are bounded more tightly; this caps the sum. The
	// code default is scaled when each item starts, for current local load.
	DefaultNeedsObservationTimeout = 60 * time.Second
	// needsObserverIdleRounds is how many planning rounds an entry survives
	// without its consumer being considered. Each FilterRentalNeedsReady call
	// is one round.
	needsObserverIdleRounds = 8
)

var needsObserverLoadPerCPU = sysload.LoadPerCPU

// NeedsObserverOptions bounds a NeedsObserver. Zero values take defaults.
type NeedsObserverOptions struct {
	MaxInFlight int
	ItemTimeout time.Duration
}

// NeedsObserver observes rental --needs publication readiness for one
// sustained planning loop (daemon, headless runner, narrate, list TUI) so
// that loop's passes never wait on R2.
//
// The pass owner snapshots the consumer's dependency generation from the
// database — consumer attempt and placement, and for every producer spec the
// resolved publisher, its status, authoritative attempt and stored
// publication sequence — and asks for an observation of exactly that
// generation. A bounded worker runs the exact ClassifyNeedsForLaunch
// classification and records the error it returned; it makes no admission
// decision and never fails a consumer. A later pass applies a completed
// observation only when its generation is still the consumer's current one,
// through the same policy the inline path uses. An observation the owner
// canceled, superseded or shut down is discarded, and one that timed out or
// whose generation moved while it ran is recorded as unknown — never as
// confirmed absence.
//
// A completed observation signals Wake when it changes what a pass would
// decide, confirms additional needs ready, the generation moved under it, or
// capacity freed for a consumer that has never been observed. The owner's
// existing dispatch policy runs another bounded round; repeating the same
// answer without progress is silent.
//
// At most one observation per consumer is outstanding, and at most
// MaxInFlight overall. The owner must Close the observer, which cancels and
// joins every worker, before closing the database.
type NeedsObserver struct {
	ctx    context.Context
	cancel context.CancelFunc
	wake   chan struct{}
	wg     sync.WaitGroup

	maxInFlight      int
	itemTimeout      time.Duration
	scaleItemTimeout bool

	mu      sync.Mutex
	closed  bool
	round   uint64
	running int
	// starved is set when a consumer with no observation of its current
	// generation was refused for capacity; the next freed slot wakes the
	// owner so it can ask again.
	starved bool
	entries map[int64]*needsEntry
}

type needsEntry struct {
	touched  uint64
	inflight *needsRequest
	result   *needsResult
	want     *needsWant
}

// needsWant is one round's request for an observation, started at the end
// of the round so first observations take free capacity before refreshes.
type needsWant struct {
	key        string
	jobID      int64
	needs      []string
	ready      []string
	database   *sql.DB
	client     *r2.Client
	unobserved bool
}

type needsRequest struct {
	key      string
	jobID    int64
	needs    []string
	ready    []string
	database *sql.DB
	client   *r2.Client
	ctx      context.Context
	cancel   context.CancelFunc
}

// needsResult is one generation's latest aggregate classification plus the
// individual needs already positively verified across observation rounds.
type needsResult struct {
	key   string
	err   error
	ready []string
}

type needsObservationKind int

const (
	needsObservedWaiting needsObservationKind = iota
	needsObservedReady
	needsObservedFailed
)

func observationKind(err error) needsObservationKind {
	switch {
	case err == nil:
		return needsObservedReady
	case confirmedCloudDependencyFailure(err):
		return needsObservedFailed
	default:
		return needsObservedWaiting
	}
}

// NewNeedsObserver creates an observer owned by the loop whose lifetime is
// parent. Cancelling parent or calling Close stops every observation.
func NewNeedsObserver(parent context.Context, opts NeedsObserverOptions) *NeedsObserver {
	if parent == nil {
		parent = context.Background()
	}
	if opts.MaxInFlight <= 0 {
		opts.MaxInFlight = DefaultNeedsObserverInFlight
	}
	scaleItemTimeout := opts.ItemTimeout <= 0
	if scaleItemTimeout {
		opts.ItemTimeout = DefaultNeedsObservationTimeout
	}
	ctx, cancel := context.WithCancel(parent)
	return &NeedsObserver{
		ctx:              ctx,
		cancel:           cancel,
		wake:             make(chan struct{}, 1),
		maxInFlight:      opts.MaxInFlight,
		itemTimeout:      opts.ItemTimeout,
		scaleItemTimeout: scaleItemTimeout,
		entries:          map[int64]*needsEntry{},
	}
}

// Wake receives one coalesced signal after a completed observation that a
// pass should act on. A nil observer's channel never fires.
func (o *NeedsObserver) Wake() <-chan struct{} {
	if o == nil {
		return nil
	}
	return o.wake
}

// Done closes when the owner cancels or closes this observer. Wake listeners
// use it to stop even when the caller's context outlives the UI program.
func (o *NeedsObserver) Done() <-chan struct{} {
	if o == nil {
		return nil
	}
	return o.ctx.Done()
}

// Close cancels every outstanding observation and waits for its worker to
// exit. Results that arrive during Close are discarded. Safe to call more
// than once and on a nil observer.
func (o *NeedsObserver) Close() {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.closed = true
	for _, entry := range o.entries {
		if entry.inflight != nil {
			entry.inflight.cancel()
			entry.inflight = nil
		}
	}
	o.entries = map[int64]*needsEntry{}
	o.mu.Unlock()
	o.cancel()
	o.wg.Wait()
}

func (o *NeedsObserver) beginRound() uint64 {
	if o == nil {
		return 0
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.round++
	return o.round
}

// endRound starts this round's wanted observations — consumers never
// observed for their current generation first — and forgets consumers no
// round has considered for a while.
func (o *NeedsObserver) endRound(round uint64) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || o.ctx.Err() != nil {
		return
	}
	var wants []*needsEntry
	for jobID, entry := range o.entries {
		if entry.touched != round {
			entry.want = nil
		}
		if entry.want != nil {
			wants = append(wants, entry)
			continue
		}
		if entry.touched+needsObserverIdleRounds < round {
			if entry.inflight != nil {
				entry.inflight.cancel()
				continue
			}
			delete(o.entries, jobID)
		}
	}
	sort.Slice(wants, func(i, j int) bool {
		a, b := wants[i].want, wants[j].want
		if a.unobserved != b.unobserved {
			return a.unobserved
		}
		return a.jobID < b.jobID
	})
	for _, entry := range wants {
		want := entry.want
		if entry.inflight != nil {
			continue
		}
		entry.want = nil
		if o.running >= o.maxInFlight {
			if want.unobserved {
				o.starved = true
			}
			continue
		}
		o.startLocked(entry, want)
	}
}

func (o *NeedsObserver) observationTimeout() time.Duration {
	if !o.scaleItemTimeout {
		return o.itemTimeout
	}
	// Read system load when this item's budget starts, not when the long-lived
	// observer is constructed. Caller-selected budgets remain untouched.
	return sysload.ScaleBudgetFor(o.itemTimeout, needsObserverLoadPerCPU())
}

func (o *NeedsObserver) startLocked(entry *needsEntry, want *needsWant) {
	ctx, cancel := context.WithTimeout(o.ctx, o.observationTimeout())
	// The request's pointer identity is its token: only the entry's current
	// inflight request may settle a result.
	req := &needsRequest{
		key:      want.key,
		jobID:    want.jobID,
		needs:    want.needs,
		ready:    append([]string(nil), want.ready...),
		database: want.database,
		client:   want.client,
		ctx:      ctx,
		cancel:   cancel,
	}
	entry.inflight = req
	o.running++
	o.wg.Add(1)
	go o.run(req)
}

// admit is the pass owner's side: database reads only. It applies the
// latest completed observation of the consumer's current generation, if
// any, and asks for a fresh one when the answer may still change.
func (o *NeedsObserver) admit(ctx context.Context, database *sql.DB, client *r2.Client, original *db.Job) (needsAdmission, error, error) {
	job, decision, reason, decided := currentNeedsConsumer(database, original)
	if decided {
		o.forget(original.ID)
		return decision, reason, nil
	}
	if err := classifyNeedsLocally(ctx, database, job); err != nil {
		// Waiting is settled from the database alone; nothing to observe.
		o.forget(job.ID)
		return needsDeferred, cloudDependencyDiagnosis(job, err), nil
	}
	key, err := needsGenerationKey(ctx, database, job)
	if err != nil {
		return needsDeferred, fmt.Errorf("job %s dependency generation is unknown: %w", ids.FormatJobID(job.ID), err), nil
	}
	observed := o.observe(key, job, database, client)
	if observed == nil {
		return needsDeferred, fmt.Errorf("job %s dependency readiness is being observed", ids.FormatJobID(job.ID)), nil
	}
	decision, reason, fatal := applyCloudNeedsClassification(database, job, observed.err)
	if decision == needsFailed && fatal == nil {
		o.forget(job.ID)
	}
	return decision, reason, fatal
}

// observe returns the completed observation of generation key, or nil when
// there is none, and records this round's want for a fresh one. A consumer
// keeps at most one outstanding request; one for a superseded generation is
// canceled here and its completion is discarded.
func (o *NeedsObserver) observe(key string, job *db.Job, database *sql.DB, client *r2.Client) *needsResult {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || o.ctx.Err() != nil {
		return nil
	}
	entry := o.entries[job.ID]
	if entry == nil {
		entry = &needsEntry{}
		o.entries[job.ID] = entry
	}
	entry.touched = o.round
	if entry.inflight != nil && entry.inflight.key != key {
		entry.inflight.cancel()
		// Cancellation does not release ownership until the transport returns.
	}
	var current *needsResult
	if entry.result != nil && entry.result.key == key {
		current = entry.result
	}
	// A verified publication or a confirmed failure is final for this exact
	// generation; only unconfirmed needs in a waiting answer are asked again. Actual
	// launch re-verifies a ready publication itself.
	if current == nil || observationKind(current.err) == needsObservedWaiting {
		var ready []string
		if current != nil {
			ready = append([]string(nil), current.ready...)
		}
		entry.want = &needsWant{
			key:        key,
			jobID:      job.ID,
			needs:      append([]string(nil), job.Needs...),
			ready:      ready,
			database:   database,
			client:     client,
			unobserved: current == nil,
		}
	} else {
		entry.want = nil
	}
	return current
}

func (o *NeedsObserver) forget(jobID int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	entry := o.entries[jobID]
	if entry == nil {
		return
	}
	if entry.inflight != nil {
		entry.inflight.cancel()
		entry.result = nil
		entry.want = nil
		return
	}
	delete(o.entries, jobID)
}

// run is one bounded observation. It classifies, then re-reads the
// generation so a result can only ever stand for the generation it saw.
func (o *NeedsObserver) run(req *needsRequest) {
	defer o.wg.Done()
	defer req.cancel()
	ready := append([]string(nil), req.ready...)
	knownReady := make(map[string]struct{}, len(ready))
	for _, spec := range ready {
		knownReady[spec] = struct{}{}
	}
	var err error
	for _, spec := range req.needs {
		if _, ok := knownReady[spec]; ok {
			continue
		}
		if req.ctx.Err() != nil {
			err = fmt.Errorf("%w: observation budget exhausted", cloudneeds.ErrArtifactPublicationUnknown)
			break
		}
		_, checkErr := ClassifyNeedsForLaunch(req.ctx, req.database, req.client, &db.Job{ID: req.jobID, Needs: []string{spec}})
		if checkErr == nil {
			ready = append(ready, spec)
			continue
		}
		if confirmedCloudDependencyFailure(checkErr) {
			err = checkErr
			break
		}
		err = checkErr
	}
	if len(ready) == len(req.needs) {
		err = nil
	}
	if ctxErr := req.ctx.Err(); ctxErr != nil {
		// A cut-off observation proves nothing, whatever the transport
		// reported: never let it carry a confirmed-absence sentinel.
		detail := ""
		if err != nil {
			detail = fmt.Sprintf(" (last result: %v)", err)
		}
		err = fmt.Errorf("%w: observation for job %s did not complete: %v%s",
			cloudneeds.ErrArtifactPublicationUnknown, ids.FormatJobID(req.jobID), ctxErr, detail)
	}
	moved := false
	if o.ctx.Err() == nil {
		if post, postErr := o.generationOf(req); postErr != nil || post != req.key {
			moved = true
			err = fmt.Errorf("%w: dependency generation of job %s moved during observation",
				cloudneeds.ErrArtifactPublicationUnknown, ids.FormatJobID(req.jobID))
		}
	}
	o.settle(req, err, moved, ready)
}

func (o *NeedsObserver) generationOf(req *needsRequest) (string, error) {
	job, err := db.GetJobByID(req.database, req.jobID)
	if err != nil {
		return "", err
	}
	if job == nil {
		return "", fmt.Errorf("job %s is gone", ids.FormatJobID(req.jobID))
	}
	return needsGenerationKey(o.ctx, req.database, job)
}

func (o *NeedsObserver) settle(req *needsRequest, err error, moved bool, ready []string) {
	o.mu.Lock()
	o.running--
	wake := false
	if o.starved {
		o.starved = false
		wake = true
	}
	entry := o.entries[req.jobID]
	current := !o.closed && o.ctx.Err() == nil && entry != nil && entry.inflight == req
	if current {
		entry.inflight = nil
		previous := needsObservedWaiting
		progress := len(ready) > 0
		if entry.result != nil && entry.result.key == req.key {
			previous = observationKind(entry.result.err)
			progress = len(ready) > len(entry.result.ready)
		}
		entry.result = &needsResult{key: req.key, err: err, ready: append([]string(nil), ready...)}
		if progress || moved || (req.ctx.Err() != nil && entry.want != nil) || observationKind(err) != previous {
			wake = true
		}
	}
	closed := o.closed
	o.mu.Unlock()
	if wake && !closed {
		select {
		case o.wake <- struct{}{}:
		default:
		}
	}
}

// needsGenerationKey identifies the dependency generation an observation
// answers for: the consumer's attempt and placement and, per producer spec,
// the resolved publisher, its status, authoritative attempt and stored
// publication sequence. Database reads only.
func needsGenerationKey(ctx context.Context, database *sql.DB, job *db.Job) (string, error) {
	var key strings.Builder
	fmt.Fprintf(&key, "job=%d run=%d launch=%d status=%s",
		job.ID, int64Value(job.LatestRunID), int64Value(job.LaunchID), job.EffectiveStatus())
	for _, spec := range job.Needs {
		parsed, err := runner.ParseNeedsSpec(spec)
		if err != nil {
			return "", fmt.Errorf("parse --needs %q: %w", spec, err)
		}
		if parsed.IsAsset() {
			fmt.Fprintf(&key, "|%q", spec)
			continue
		}
		producer, err := db.ResolveArtifactProducer(ctx, database, parsed.Path, parsed.Version)
		if err != nil {
			return "", fmt.Errorf("lookup producer for %q: %w", spec, err)
		}
		if producer == nil {
			return "", fmt.Errorf("producer for %q not found", spec)
		}
		runID := int64Value(producer.LatestRunID)
		var sequence int64
		if runID > 0 {
			state, err := db.GetAttemptPublicationState(database, runID)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return "", fmt.Errorf("read publication state for %q: %w", spec, err)
			}
			if state != nil {
				sequence = state.Sequence
			}
		}
		fmt.Fprintf(&key, "|%q->%d/%s/%s/%d/%d", spec, producer.ID, producer.Status, producer.EffectiveStatus(), runID, sequence)
	}
	return key.String(), nil
}

func int64Value(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}
