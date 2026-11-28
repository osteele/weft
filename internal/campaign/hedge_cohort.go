package campaign

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/bidding"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

type hedgeExecutionGrant struct {
	AttemptID     int64 `json:"attempt_id"`
	CohortID      int64 `json:"cohort_id"`
	GrantedAtUnix int64 `json:"granted_at_unix"`
	ExpiresAtUnix int64 `json:"expires_at_unix"`
}

type hedgePublicationGrant struct {
	AttemptID      int64 `json:"attempt_id"`
	CohortID       int64 `json:"cohort_id"`
	AuthorityEpoch int64 `json:"authority_epoch"`
	GrantedAtUnix  int64 `json:"granted_at_unix"`
	ExpiresAtUnix  int64 `json:"expires_at_unix"`
}

type hedgeExecutionStarted struct {
	JobID            int64 `json:"job_id"`
	AttemptID        int64 `json:"attempt_id"`
	StartedUnix      int64 `json:"started_unix"`
	ObservedLiveUnix int64 `json:"observed_live_unix"`
}

// hedgeLaunchBatch is a barrier between launch-row registration and provider
// creation. Every physical slot and attempt is durably reserved before any
// provider create can spend money.
type hedgeLaunchBatch struct {
	mu          sync.Mutex
	database    *sql.DB
	r2          *r2.Client
	jobs        []*db.Job
	deadline    time.Time
	launchIDs   []int64
	attemptJobs [][]*db.Job
	registered  []bool
	ready       chan struct{}
	finished    bool
	err         error
}

func newHedgeLaunchBatch(database *sql.DB, r2Client *r2.Client, jobs []*db.Job, slots int, deadline time.Time) *hedgeLaunchBatch {
	return &hedgeLaunchBatch{
		database:    database,
		r2:          r2Client,
		jobs:        jobs,
		deadline:    deadline,
		launchIDs:   make([]int64, slots),
		attemptJobs: make([][]*db.Job, slots),
		registered:  make([]bool, slots),
		ready:       make(chan struct{}),
	}
}

func (b *hedgeLaunchBatch) register(slot int, launchID int64) ([]*db.Job, error) {
	b.mu.Lock()
	if slot < 0 || slot >= len(b.launchIDs) || launchID <= 0 || b.registered[slot] {
		b.mu.Unlock()
		return nil, fmt.Errorf("invalid hedge launch registration slot=%d launch=%d", slot, launchID)
	}
	if b.finished && b.err != nil {
		err := b.err
		b.mu.Unlock()
		return nil, err
	}
	b.launchIDs[slot] = launchID
	b.registered[slot] = true
	all := true
	for _, registered := range b.registered {
		all = all && registered
	}
	if all && !b.finished {
		b.finished = true
		b.err = b.reserveLocked()
		close(b.ready)
	}
	ready := b.ready
	b.mu.Unlock()
	<-ready
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return nil, b.err
	}
	return append([]*db.Job(nil), b.attemptJobs[slot]...), nil
}

func (b *hedgeLaunchBatch) abortUnregistered(slot int, cause error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if slot >= 0 && slot < len(b.registered) && !b.registered[slot] && !b.finished {
		b.finished = true
		b.err = cause
		close(b.ready)
	}
}

func (b *hedgeLaunchBatch) cohortID() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.launchIDs[0]
}

func (b *hedgeLaunchBatch) reserveLocked() error {
	cohortID := b.launchIDs[0]
	if err := db.RegisterHedgeCohort(b.database, cohortID, b.launchIDs, len(b.launchIDs), b.deadline); err != nil {
		return fmt.Errorf("reserve hedge cohort %d: %w", cohortID, err)
	}
	for _, launchID := range b.launchIDs {
		if err := db.SetLaunchHedgeCohort(b.database, launchID, cohortID); err != nil {
			return fmt.Errorf("set hedge cohort on launch %d: %w", launchID, err)
		}
	}
	grantTime := time.Now().Unix()
	for slot, launchID := range b.launchIDs {
		attemptJobs := make([]*db.Job, 0, len(b.jobs))
		for jobIndex, job := range b.jobs {
			if slot == 0 {
				if err := db.SetJobCampaignIndex(b.database, job.ID, jobIndex); err != nil {
					return fmt.Errorf("set campaign index for hedge job %d: %w", job.ID, err)
				}
			}
			attemptID, err := db.CreateHedgeAttempt(b.database, job.ID, launchID, cohortID)
			if err != nil {
				return fmt.Errorf("create hedge attempt for job %d launch %d: %w", job.ID, launchID, err)
			}
			attemptJob, err := db.BuildHedgeAttemptJob(b.database, job.ID, attemptID)
			if err != nil {
				return fmt.Errorf("build hedge attempt job %d attempt %d: %w", job.ID, attemptID, err)
			}
			grant := hedgeExecutionGrant{AttemptID: attemptID, CohortID: cohortID, GrantedAtUnix: grantTime, ExpiresAtUnix: b.deadline.Unix()}
			data, err := json.Marshal(grant)
			if err != nil {
				return err
			}
			if err := b.r2.PutObject(context.Background(), r2keys.HedgeExecutionGrant(attemptID), strings.NewReader(string(data)), "application/json"); err != nil {
				return fmt.Errorf("publish execution grant for hedge attempt %d: %w", attemptID, err)
			}
			attemptJobs = append(attemptJobs, attemptJob)
		}
		b.attemptJobs[slot] = attemptJobs
	}
	return nil
}

type hedgeLaunchResult struct {
	Slot     int
	Offer    cloud.Offer
	LaunchID int64
	Err      error
}

func launchHedgeCandidates(offers []cloud.Offer, launch func(slot int, offer cloud.Offer) (int64, error)) []hedgeLaunchResult {
	results := make([]hedgeLaunchResult, len(offers))
	var wg sync.WaitGroup
	for slot, offer := range offers {
		wg.Add(1)
		go func(slot int, offer cloud.Offer) {
			defer wg.Done()
			id, err := launch(slot, offer)
			results[slot] = hedgeLaunchResult{Slot: slot, Offer: offer, LaunchID: id, Err: err}
		}(slot, offer)
	}
	wg.Wait()
	return results
}

func cloneHedgeGroup(group InstanceGroup) InstanceGroup {
	return cloneInstanceGroupWithJobs(group, group.Jobs)
}

func hedgeHistoryAllows(database *sql.DB, jobs []*db.Job) bool {
	if database == nil || len(jobs) == 0 {
		return false
	}
	for _, job := range jobs {
		if job == nil {
			return false
		}
		hedged, err := db.IsHedgedJob(database, job.ID)
		if err != nil || hedged {
			return false
		}
	}
	return true
}

func hedgeGroupCanBeHedged(database *sql.DB, group InstanceGroup) bool {
	return database != nil && hedgeGroupEligible(group) &&
		!groupHasIntraGroupNeedsEdge(group) && !groupHasIntraGroupDepSpecEdge(group) &&
		hedgeHistoryAllows(database, group.Jobs)
}

func hedgeOffersForGroup(ctx context.Context, database *sql.DB, cfg *config.Config, group InstanceGroup, primary cloud.Offer, clients []cloud.Client, survival *bidding.SurvivalModel, strategy bidding.SelectionStrategy, minSurvival float64, setupFactory SetupOverheadFactory, retryTimeAttemptIDs map[int64]int64) ([]cloud.Offer, time.Time) {
	if cfg == nil || !hedgeGroupCanBeHedged(database, group) {
		return nil, time.Time{}
	}
	// A retry-time admission authorizes one queued attempt, not speculative
	// siblings. Retain its ordinary atomic claim even if a concurrent successor
	// has expired the grant since admission.
	for _, job := range group.Jobs {
		if retryTimeAttemptIDs[job.ID] > 0 {
			return nil, time.Time{}
		}
	}
	h := cfg.Campaign.Hedge.WithDefaults()
	if !h.Enabled {
		return nil, time.Time{}
	}
	setup := bidding.ConstantSetup(0)
	if setupFactory != nil {
		setup = setupFactory(group)
	}
	candidates, err, _ := searchAllProvidersWithDiagnostics(clients, offerConstraintsForGroup(group, cfg.CampaignReliability()), cloud.Provider(strings.TrimSpace(group.Provider)))
	if err != nil {
		return nil, time.Time{}
	}
	if affinity := effectiveMachineAffinity(nil, group.Jobs); len(affinity) > 0 {
		candidates = filterOffersByMachineAffinity(candidates, affinity)
	}
	if jobsRequireMachineIdentity(group.Jobs) {
		// Every hedge sibling holds its machine for the job's distinct group,
		// so siblings get the same exclusions as the primary placement.
		excluded, err := distinctGroupExcludedMachines(ctx, database, group.Jobs)
		if err != nil {
			return nil, time.Time{}
		}
		candidates = filterOffersForDistinctGroup(candidates, excluded)
	}
	offers := make([]cloud.Offer, 0, h.Count)
	if hedgeOfferEligible(h, primary) {
		offers = append(offers, primary)
	}
	for len(offers) < h.Count {
		eligible := candidates[:0]
		for _, candidate := range candidates {
			if !hedgeOfferEligible(h, candidate) {
				continue
			}
			distinct := true
			for _, selected := range offers {
				if candidate.Provider == selected.Provider && strings.TrimSpace(candidate.MachineID) == strings.TrimSpace(selected.MachineID) {
					distinct = false
					break
				}
			}
			if distinct {
				eligible = append(eligible, candidate)
			}
		}
		candidates = eligible
		if len(candidates) == 0 {
			break
		}
		candidate := rankOfferWithProfile(group, candidates, survival, 0, setup, strategy.Profile(), minSurvival)
		if candidate.Err != nil || candidate.Offer == nil {
			break
		}
		offers = append(offers, *candidate.Offer)
	}
	if len(offers) < 2 {
		return nil, time.Time{}
	}
	deadline := hedgeStartupDeadline(h, offers, time.Now())
	if !deadline.After(time.Now()) {
		return nil, time.Time{}
	}
	return offers, deadline
}

func writeHedgePublicationGrant(r2Client *r2.Client, cohortID, attemptID, epoch int64, expires time.Time) error {
	if r2Client == nil || cohortID <= 0 || attemptID <= 0 || epoch <= 0 || (!expires.IsZero() && !expires.After(time.Now())) {
		return fmt.Errorf("invalid hedge publication grant")
	}
	data, err := json.Marshal(hedgePublicationGrant{AttemptID: attemptID, CohortID: cohortID, AuthorityEpoch: epoch, GrantedAtUnix: time.Now().Unix(), ExpiresAtUnix: unixIfSet(expires)})
	if err != nil {
		return err
	}
	return r2Client.PutObject(context.Background(), r2keys.HedgePublicationGrant(attemptID), strings.NewReader(string(data)), "application/json")
}

func unixIfSet(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}

// hedgeAttemptMayPublish gates the durable authority grant, not artifact
// readiness. A successful terminal command may still be draining uploads;
// downstream --needs admission uses its separate publication-state gate.
func hedgeAttemptMayPublish(attempt db.HedgeAttempt, now time.Time) bool {
	if attempt.CancelRequestedAt != nil || attempt.CancelDeliveredAt != nil || attempt.AbandonedAt != nil {
		return false
	}
	if attempt.Status == db.StatusCompleted && attempt.EndTime != nil {
		return attempt.ExitCode == nil || *attempt.ExitCode == 0
	}
	if attempt.LaunchTerminationRequestedAt != nil || attempt.LaunchStatus == db.LaunchStatusFailed || attempt.LaunchStatus == db.LaunchStatusCancelled {
		return false
	}
	if attempt.EndTime != nil || attempt.LaunchStatus == db.LaunchStatusCompleted || attempt.LastObservedLiveAt == nil {
		return false
	}
	age := now.Unix() - *attempt.LastObservedLiveAt
	return age >= 0 && age <= int64(db.HedgeExecutionLiveFreshness/time.Second)
}

func reconcileHedgeCohort(database *sql.DB, r2Client *r2.Client, cohortID int64, now time.Time) (db.HedgeDecision, error) {
	if database == nil || r2Client == nil || cohortID <= 0 {
		return db.HedgeDecision{}, nil
	}
	attempts, err := db.HedgeAttemptsForCohort(database, cohortID)
	if err != nil {
		return db.HedgeDecision{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, attempt := range attempts {
		data, err := r2Client.GetObject(ctx, r2keys.HedgeExecutionStarted(attempt.JobID, attempt.AttemptID))
		if err != nil {
			continue
		}
		var marker hedgeExecutionStarted
		if json.Unmarshal(data, &marker) != nil || marker.JobID != attempt.JobID || marker.AttemptID != attempt.AttemptID || marker.StartedUnix <= 0 || (marker.ObservedLiveUnix > 0 && marker.ObservedLiveUnix < marker.StartedUnix) {
			continue
		}
		if attempt.ExecutionStartedAt == nil {
			if err := db.RecordHedgeExecutionStarted(database, attempt.AttemptID, time.Unix(marker.StartedUnix, 0)); err != nil {
				continue
			}
		}
		if marker.ObservedLiveUnix > 0 {
			if err := db.RecordHedgeExecutionObservedLive(database, attempt.AttemptID, time.Unix(marker.ObservedLiveUnix, 0)); err != nil {
				continue
			}
		}
	}
	decision, err := db.ReconcileHedgeCohort(database, cohortID, now)
	if err != nil {
		return db.HedgeDecision{}, err
	}
	attempts, err = db.HedgeAttemptsForCohort(database, cohortID)
	if err != nil {
		return db.HedgeDecision{}, err
	}
	publishable := make(map[int64]bool, len(attempts))
	for _, attempt := range attempts {
		publishable[attempt.AttemptID] = hedgeAttemptMayPublish(attempt, now)
	}
	var deliveryErr error
	for jobID, attemptID := range decision.Authorities {
		if !publishable[attemptID] {
			continue
		}
		epoch := decision.AuthorityEpochs[jobID]
		if epoch > 0 {
			if err := writeHedgePublicationGrant(r2Client, cohortID, attemptID, epoch, time.Time{}); err != nil {
				deliveryErr = errors.Join(deliveryErr, err)
			}
		}
	}
	pending, err := db.PendingHedgeCancellations(database, cohortID)
	if err != nil {
		return decision, errors.Join(deliveryErr, err)
	}
	for _, cancellation := range pending {
		if err := SendCancelAttempts(ctx, r2Client, cancellation.LaunchID, []int64{cancellation.AttemptID}); err != nil {
			_ = RecordCancelAttemptsDeliveryFailure(database, cancellation.LaunchID, []int64{cancellation.AttemptID}, "hedge cohort loser", err)
			continue
		}
		if err := db.AckHedgeCancellation(database, cancellation.AttemptID); err != nil {
			return decision, errors.Join(deliveryErr, err)
		}
	}
	return decision, deliveryErr
}

func containsInt64(values []int64, target int64) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func hedgeSpeculativeOrder(jobID int64, jobs []*db.Job, slot int) int {
	var peers []*db.Job
	var priority int
	for _, job := range jobs {
		if job == nil || job.ID != jobID {
			continue
		}
		priority = job.Priority
		break
	}
	for _, job := range jobs {
		if job != nil && job.Priority == priority {
			peers = append(peers, job)
		}
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].ID < peers[j].ID })
	for i, job := range peers {
		if job.ID == jobID && len(peers) > 0 {
			return (i - slot%len(peers) + len(peers)) % len(peers)
		}
	}
	return 0
}
