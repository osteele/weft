package campaign

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// Placement classification belongs to the request context. Cancellation must
// return an error without publishing reuse, launch, or blocking verdicts.
// A private one-connection pool exposes connection waits; the matching live
// request proves that the fixture can produce a real launch classification.
func plannerCancellationFixture(t *testing.T) (*sql.DB, *db.Job, PlanOptions) {
	t.Helper()
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python probe.py", "cloud", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: %v, %v", job, err)
	}

	// One compatible offer per group, seeded the way the autopilot seeds a
	// cached snapshot, so a live request classifies the job as launchable.
	offers := []cloud.Offer{{
		ProviderID: "a", Provider: cloud.ProviderVastai, MachineID: "140870",
		GPUName: "RTX 2060", GPUMemGB: 6, NumGPUs: 1, CostPerHour: 0.05,
		Reliability: 0.99, DiskSpaceGB: 500, CUDAVersion: 12.8,
	}}
	options := defaultPlanOptions()
	options.RawOffers = []GroupRawOffers{}
	for _, g := range GroupByAffinity([]*db.Job{job}, nil) {
		options.RawOffers = append(options.RawOffers, GroupRawOffers{Group: g, Offers: offers})
	}
	if len(options.RawOffers) == 0 {
		t.Fatal("GroupByAffinity produced no group for the queued job")
	}
	return database, job, options
}

func buildPlacementPlanForFixture(t *testing.T, database *sql.DB, job *db.Job, options PlanOptions, ctx context.Context) (AutoPlacementPlan, error) {
	t.Helper()
	return BuildAutoPlacementPlanWithOptions(
		ctx, database, nil, nil, []*db.Job{job}, nil, nil, nil, nil, 0, options,
	)
}

func assertNoPlacementPlan(t *testing.T, plan AutoPlacementPlan) {
	t.Helper()
	if len(plan.ReuseAssignments) != 0 ||
		len(plan.LaunchGroups) != 0 ||
		len(plan.LaunchJobIDs) != 0 ||
		len(plan.BlockedReasons) != 0 ||
		len(plan.BlockedReasonDetails) != 0 ||
		len(plan.BlockedReasonFingerprints) != 0 ||
		len(plan.BlockedDiagnoses) != 0 {
		t.Fatalf("canceled placement request produced an apparently valid plan: "+
			"reuse=%d launch_groups=%d launch_jobs=%d blocked=%d",
			len(plan.ReuseAssignments), len(plan.LaunchGroups), len(plan.LaunchJobIDs), len(plan.BlockedReasons))
	}
}

// Positive control: with a live context and a free database, the same request
// classifies the queued job. Without this control, a harness mistake (for
// example groups that never reach the estimator) could make the canceled
// variants pass vacuously.
func TestAutoPlacementPlanLiveRequestClassifiesJob(t *testing.T) {
	database, job, options := plannerCancellationFixture(t)

	plan, err := buildPlacementPlanForFixture(t, database, job, options, t.Context())
	if err != nil {
		t.Fatalf("BuildAutoPlacementPlanWithOptions (live request): %v", err)
	}
	if len(plan.LaunchJobIDs) != 1 || plan.LaunchJobIDs[0] != job.ID {
		t.Fatalf("live request classification = launch_jobs=%v blocked=%v, want the queued job %d launchable",
			plan.LaunchJobIDs, plan.BlockedReasons, job.ID)
	}
}

// A canceled placement request must fail the planner instead of producing a
// plan — the estimator runs on the request context, so cancellation unwinds
// as an error and every plan surface stays empty.
func TestAutoPlacementPlanCanceledRequestProducesNoPlan(t *testing.T) {
	database, job, options := plannerCancellationFixture(t)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	plan, err := buildPlacementPlanForFixture(t, database, job, options, ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request error = %v, want context.Canceled", err)
	}
	assertNoPlacementPlan(t, plan)
}

// A canceled placement request must not stay blocked waiting for a database
// connection. The single connection slot is held for the whole call, so the
// estimator's reads can only proceed by ignoring the request context; the
// safety valve releases the slot after 2s so a regression fails loudly
// (a background-context estimate completes and builds a plan) instead of
// hanging the test run. Same convention as
// TestEstimateGroupDisksDeadlineDiscardsPartialEstimates.
func TestAutoPlacementPlanCanceledRequestDoesNotWaitOnDatabase(t *testing.T) {
	database, job, options := plannerCancellationFixture(t)
	database.SetMaxOpenConns(1)
	occupied, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	release := time.AfterFunc(2*time.Second, func() { _ = occupied.Close() })
	defer release.Stop()

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	plan, err := buildPlacementPlanForFixture(t, database, job, options, ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled request while connection held: error = %v, want context.DeadlineExceeded", err)
	}
	assertNoPlacementPlan(t, plan)
}

func TestAutoPlacementPlanDefaultPreparationDeadlineWhileDatabasePoolIsBusy(t *testing.T) {
	database, job, options := plannerCancellationFixture(t)
	database.SetMaxOpenConns(1)
	occupied, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	synctest.Test(t, func(t *testing.T) {
		release := time.AfterFunc(time.Hour, func() { _ = occupied.Close() })
		defer release.Stop()

		plan, err := buildPlacementPlanForFixture(t, database, job, options, context.Background())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("preparation with an occupied database pool: error = %v, want deadline exceeded", err)
		}
		assertNoPlacementPlan(t, plan)
	})
}

func TestAutoPlacementPlanPreparationDeadlineDoesNotLimitQuotePhase(t *testing.T) {
	database, job, options := plannerCancellationFixture(t)
	offers := options.RawOffers[0].Offers
	options.RawOffers = nil
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		SearchOffersFunc: func(cloud.OfferConstraints) ([]cloud.Offer, error) {
			time.Sleep(3 * time.Minute)
			return offers, nil
		},
	}

	synctest.Test(t, func(t *testing.T) {
		plan, err := BuildAutoPlacementPlanWithOptions(
			context.Background(), database, nil, []cloud.Client{client},
			[]*db.Job{job}, nil, nil, nil, nil, 0, options,
		)
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.LaunchJobIDs) != 1 || plan.LaunchJobIDs[0] != job.ID {
			t.Fatalf("quote completed after preparation: launch jobs = %v blocked = %v, want job %d launchable",
				plan.LaunchJobIDs, plan.BlockedReasons, job.ID)
		}
	})
}

func TestAutoPlannerCandidatePreparationDeadlineDiscardsPlan(t *testing.T) {
	for _, mode := range []CandidatePlanMode{CandidatePlanModeFull, CandidatePlanModeMergedPreferred, CandidatePlanModeParallelPreferred} {
		for _, behavior := range []string{"live", "auto_busy", "manual_busy"} {
			busy := behavior != "live"
			name := candidatePlanModeLabel(mode) + "/" + behavior
			t.Run(name, func(t *testing.T) {
				database, first, fixture := plannerCancellationFixture(t)
				secondID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python second.py", "cloud", "")
				if err != nil {
					t.Fatal(err)
				}
				second, err := db.GetJobByID(database, secondID)
				if err != nil || second == nil {
					t.Fatalf("second queued job: %v, %v", second, err)
				}
				database.SetMaxOpenConns(1)
				parent := context.Background()
				groups, err := EstimateGroupDisks(parent, []InstanceGroup{
					cloneInstanceGroupWithJobs(fixture.RawOffers[0].Group, []*db.Job{first}),
					cloneInstanceGroupWithJobs(fixture.RawOffers[0].Group, []*db.Job{second}),
				}, database, nil)
				if err != nil {
					t.Fatalf("initial disk preparation: %v", err)
				}
				raw := make([]GroupRawOffers, len(groups))
				for i, group := range groups {
					raw[i] = GroupRawOffers{Group: group, Offers: fixture.RawOffers[0].Offers}
				}
				options := AutoPlannerOptions(nil)
				options.CachedOffersOnly = true
				if behavior != "manual_busy" {
					// The AP entry point owns this budget; launch consumers
					// share scoring options without acquiring its deadline.
					options.preparationTimeout = PlacementPreparationTimeout
				}
				profile := AutoPlannerProfile(nil)
				synctest.Test(t, func(t *testing.T) {
					var occupied *sql.Conn
					var release *time.Timer
					var occupiedAt time.Time
					defer func() {
						if release != nil {
							release.Stop()
						}
						if occupied != nil {
							_ = occupied.Close()
						}
					}()
					reachedDerivedPreparation := false
					progress := func(p PlanProgress) {
						if p.Phase != "Checking reusable instances" {
							return
						}
						reachedDerivedPreparation = true
						if busy && occupied == nil {
							occupied, err = database.Conn(parent)
							if err != nil {
								t.Errorf("occupy pool after initial preparation: %v", err)
								return
							}
							occupiedAt = time.Now()
							release = time.AfterFunc(3*time.Minute, func() { _ = occupied.Close() })
						}
					}
					plans := BuildProfilePlansFromSplitRawWithPlanSpecsAndOptions(
						parent, database, nil, groups, raw, nil, nil, nil, nil,
						[]ProfilePlanSpec{{Profile: profile, CandidateMode: mode}}, 0.95, 0, progress, options,
					)
					if !reachedDerivedPreparation {
						t.Fatal("fixture did not reach derived candidate preparation")
					}
					plan, ok := plans[profile.ID]
					if !ok {
						t.Fatal("fixture did not produce its profile result")
					}
					if behavior == "auto_busy" {
						if plan.NewCandidate != nil || len(plan.ReuseAssignments) != 0 {
							t.Fatal("expired candidate preparation produced an execution plan")
						}
					} else {
						if plan.NewCandidate == nil {
							t.Fatal("live candidate preparation did not produce an execution plan")
						}
						membership := make(map[int64]int)
						for _, group := range plan.NewCandidate.Groups {
							for _, job := range group.Jobs {
								membership[job.ID]++
							}
						}
						if len(membership) != 2 || membership[first.ID] != 1 || membership[second.ID] != 1 {
							t.Fatalf("live candidate lost or duplicated queued jobs: %v", membership)
						}
						if behavior == "manual_busy" {
							if time.Since(occupiedAt) < 3*time.Minute {
								t.Fatal("manual launch did not wait for its inherited-context database read")
							}
							choices := BuildParetoTradeoffOptions(plans)
							if len(choices) != 1 || choices[0].ID != profile.ID {
								t.Fatalf("manual launch lost its selectable tradeoff: %+v", choices)
							}
						}
					}
					if err := parent.Err(); err != nil {
						t.Fatalf("candidate preparation canceled its parent: %v", err)
					}
				})
			})
		}
	}
}

func TestDerivedDiskErrorsPreserveLaterCancellation(t *testing.T) {
	single := func(class string, id int64) InstanceGroup {
		return InstanceGroup{GPUClass: class, GPUMemGB: 24, NumGPUs: 1, DiskGB: 70, Jobs: []*db.Job{{ID: id}}}
	}
	pair := func(class string, id int64) InstanceGroup {
		group := single(class, id)
		group.Jobs = append(group.Jobs, &db.Job{ID: id + 1})
		return group
	}
	cases := []struct {
		name   string
		groups []InstanceGroup
		shape  func([]InstanceGroup, GroupDiskEstimatorFunc) error
	}{
		{
			name:   "merged_groups",
			groups: []InstanceGroup{single("A40", 1), single("A40", 2), single("H100", 3), single("H100", 4)},
			shape: func(groups []InstanceGroup, estimator GroupDiskEstimatorFunc) error {
				_, err := MergeCompatibleGroupsWithDisk(groups, estimator)
				return err
			},
		},
		{
			name:   "packed_groups",
			groups: []InstanceGroup{pair("A40", 1), pair("H100", 3)},
			shape: func(groups []InstanceGroup, estimator GroupDiskEstimatorFunc) error {
				_, err := PackSingleGPUJobs(groups, estimator)
				return err
			},
		},
		{
			name:   "merge_then_pack",
			groups: []InstanceGroup{single("A40", 1), single("A40", 2), pair("H100", 3)},
			shape: func(groups []InstanceGroup, estimator GroupDiskEstimatorFunc) error {
				_, _, _, err := CandidateGroupings(groups, estimator)
				return err
			},
		},
	}
	for _, tc := range cases {
		for _, cancellation := range []error{context.Canceled, context.DeadlineExceeded} {
			t.Run(tc.name+"/"+cancellation.Error(), func(t *testing.T) {
				ordinary := errors.New("disk history unavailable")
				calls := 0
				err := tc.shape(tc.groups, func(InstanceGroup) (int, error) {
					calls++
					if calls == 1 {
						return 0, ordinary
					}
					return 0, cancellation
				})
				if !errors.Is(err, ordinary) || !errors.Is(err, cancellation) {
					t.Fatalf("shaping error %v must preserve both the initial failure and later %v", err, cancellation)
				}
			})
		}
	}
}
