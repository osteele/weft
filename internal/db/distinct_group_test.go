package db

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

// These pin the ledger side of `weft run --distinct-group KEY`: the claim
// transaction is where two jobs of one group are kept off one provider
// physical machine, whatever planned the placement.

const distinctGroupA = `{"distinct_group":"exp596/target-a"}`

func boundLaunchID(t *testing.T, database *sql.DB, jobID int64) *int64 {
	t.Helper()
	job, err := GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID(%d): %+v %v", jobID, job, err)
	}
	return job.LaunchID
}

func pendingLaunchOnMachine(t *testing.T, database *sql.DB, provider, machineID string) int64 {
	t.Helper()
	return launchWithStatus(t, database, LaunchStatusLaunching, provider, machineID)
}

func launchWithStatus(t *testing.T, database *sql.DB, status, provider, machineID string) int64 {
	t.Helper()
	launchID, err := CreateLaunch(database, &Launch{
		Status:    status,
		Provider:  provider,
		MachineID: machineID,
		GPUSpec:   "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	return launchID
}

// Exclusive rentals are separate instance IDs; two of them can sit on one
// physical machine. That is the case the group exists to refuse.
func TestDistinctGroupRefusesSecondMemberOnSamePhysicalMachine(t *testing.T) {
	database := setupTestDB(t)
	first := pinnedTestJob(t, database, distinctGroupA)
	second := pinnedTestJob(t, database, distinctGroupA)
	rentalA := testLaunchOnMachine(t, database, "vastai", "49863")
	rentalB := testLaunchOnMachine(t, database, "vastai", "49863")

	if err := ClaimJobForLaunch(database, first, rentalA); err != nil {
		t.Fatalf("first member claim: %v", err)
	}
	err := ClaimJobForLaunch(database, second, rentalB)
	if !errors.Is(err, ErrDistinctGroupMachineConflict) {
		t.Fatalf("second member on another rental of vastai/49863: err = %v, want ErrDistinctGroupMachineConflict", err)
	}
	if got := boundLaunchID(t, database, second); got != nil {
		t.Fatalf("refused member is bound to launch %d", *got)
	}

	elsewhere := testLaunchOnMachine(t, database, "vastai", "140870")
	if err := ClaimJobForLaunch(database, second, elsewhere); err != nil {
		t.Fatalf("second member on a different machine: %v", err)
	}
	if got := boundLaunchID(t, database, second); got == nil || *got != elsewhere {
		t.Fatalf("second member bound to %v, want launch %d", got, elsewhere)
	}
}

func TestDistinctGroupWhitespaceCannotBypassPhysicalExclusion(t *testing.T) {
	database := setupTestDB(t)
	first := pinnedTestJob(t, database, distinctGroupA)
	second := pinnedTestJob(t, database, distinctGroupA)
	if err := SetJobCLIResourceOverrides(database, first, &CLIResourceOverrides{
		DistinctGroup: "\t\u2003exp596/target-a\u2003\t",
	}); err != nil {
		t.Fatal(err)
	}
	firstRental := testLaunchOnMachine(t, database, "vastai", "49863")
	secondRental := testLaunchOnMachine(t, database, "vastai", "49863")
	if err := ClaimJobForLaunch(database, first, firstRental); err != nil {
		t.Fatalf("first member claim: %v", err)
	}
	if err := ClaimJobForLaunch(database, second, secondRental); !errors.Is(err, ErrDistinctGroupMachineConflict) {
		t.Fatalf("canonical group bypassed physical exclusion: %v", err)
	}
	if got := boundLaunchID(t, database, second); got != nil {
		t.Fatalf("refused group member bound to launch %d", *got)
	}
}

// One launch is one machine, identified or not: two members never share it.
func TestDistinctGroupRefusesTwoMembersOnOneLaunch(t *testing.T) {
	database := setupTestDB(t)
	first := pinnedTestJob(t, database, distinctGroupA)
	second := pinnedTestJob(t, database, distinctGroupA)
	launch := testLaunchOnMachine(t, database, "vastai", "49863")

	if err := ClaimJobForLaunch(database, first, launch); err != nil {
		t.Fatalf("first member claim: %v", err)
	}
	if err := ClaimJobForLaunch(database, second, launch); !errors.Is(err, ErrDistinctGroupMachineConflict) {
		t.Fatalf("second member on the same launch: err = %v, want ErrDistinctGroupMachineConflict", err)
	}
}

// Machine identity is provider-qualified: the same raw id from two providers
// names two machines.
func TestDistinctGroupProviderQualifiesMachineIdentity(t *testing.T) {
	database := setupTestDB(t)
	first := pinnedTestJob(t, database, distinctGroupA)
	second := pinnedTestJob(t, database, distinctGroupA)
	vast := testLaunchOnMachine(t, database, "vastai", "49863")
	runpod := testLaunchOnMachine(t, database, "runpod", "49863")

	if err := ClaimJobForLaunch(database, first, vast); err != nil {
		t.Fatalf("vastai/49863 claim: %v", err)
	}
	if err := ClaimJobForLaunch(database, second, runpod); err != nil {
		t.Fatalf("runpod/49863 refused as if it were vastai/49863: %v", err)
	}
}

// A created rental that reports no machine, and every on-prem host, cannot be
// shown distinct, so a grouped job is never placed there.
func TestDistinctGroupUnknownIdentityNeverEarnsPlacement(t *testing.T) {
	database := setupTestDB(t)
	job := pinnedTestJob(t, database, distinctGroupA)
	unidentified := testLaunchOnMachine(t, database, "runpod", "")

	if err := ClaimJobForLaunch(database, job, unidentified); !errors.Is(err, ErrDistinctGroupMachineUnknown) {
		t.Fatalf("claim onto unidentified rental: err = %v, want ErrDistinctGroupMachineUnknown", err)
	}
	if got := boundLaunchID(t, database, job); got != nil {
		t.Fatalf("grouped job bound to unidentified launch %d", *got)
	}
	assigned, err := AssignJobHost(database, job, "host-alpha")
	if !errors.Is(err, ErrDistinctGroupMachineUnknown) || assigned {
		t.Fatalf("AssignJobHost = (%v, %v), want refusal with ErrDistinctGroupMachineUnknown", assigned, err)
	}
	if err := AssignQueuedJobToInventoryHost(database, job, "host-alpha"); !errors.Is(err, ErrDistinctGroupMachineUnknown) {
		t.Fatalf("AssignQueuedJobToInventoryHost err = %v, want ErrDistinctGroupMachineUnknown", err)
	}
}

// A launch reserved before provider create already holds its offer's machine,
// so a second admission for the group is refused before it can rent there.
func TestDistinctGroupInflightReservationExcludesMachine(t *testing.T) {
	database := setupTestDB(t)
	first := pinnedTestJob(t, database, distinctGroupA)
	second := pinnedTestJob(t, database, distinctGroupA)
	reserved := pendingLaunchOnMachine(t, database, "vastai", "49863")
	competing := pendingLaunchOnMachine(t, database, "vastai", "49863")

	if err := ClaimJobForLaunch(database, first, reserved); err != nil {
		t.Fatalf("reservation claim: %v", err)
	}
	if err := ClaimJobForLaunch(database, second, competing); !errors.Is(err, ErrDistinctGroupMachineConflict) {
		t.Fatalf("competing reservation on the in-flight machine: err = %v, want ErrDistinctGroupMachineConflict", err)
	}
}

// Six members racing for six reservations on one machine: the claim
// transaction admits exactly one.
func TestDistinctGroupConcurrentAdmissionsTakeMachineOnce(t *testing.T) {
	database := setupTestDB(t)
	const members = 6
	jobs := make([]int64, members)
	launches := make([]int64, members)
	for i := range members {
		jobs[i] = pinnedTestJob(t, database, distinctGroupA)
		launches[i] = pendingLaunchOnMachine(t, database, "vastai", "49863")
	}

	errs := make([]error, members)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range members {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = ClaimJobForLaunch(database, jobs[i], launches[i])
		}(i)
	}
	close(start)
	wg.Wait()

	admitted := 0
	for i, err := range errs {
		switch {
		case err == nil:
			admitted++
		case errors.Is(err, ErrDistinctGroupMachineConflict):
			if got := boundLaunchID(t, database, jobs[i]); got != nil {
				t.Errorf("refused job %d is bound to launch %d", jobs[i], *got)
			}
		default:
			t.Errorf("job %d claim: unexpected error %v", jobs[i], err)
		}
	}
	if admitted != 1 {
		t.Fatalf("admitted %d members onto vastai/49863, want exactly 1", admitted)
	}
}

// Accepted coverage holds the machine like --distinct-machines; a failed
// attempt produced no datapoint there and releases it.
func TestDistinctGroupCompletedCoverageHoldsFailedReleases(t *testing.T) {
	database := setupTestDB(t)
	completedLaunch := launchWithStatus(t, database, LaunchStatusCompleted, "vastai", "covered")
	failedLaunch := launchWithStatus(t, database, LaunchStatusFailed, "vastai", "failed")
	insertTestJob(t, database, 401, "python session.py", "/tmp", StatusCompleted, withLaunch(completedLaunch))
	setAttemptOutcome(t, database, 401, AttemptOutcomeCompleted)
	insertTestJob(t, database, 402, "python session.py", "/tmp", StatusFailed, withLaunch(failedLaunch))
	setAttemptOutcome(t, database, 402, AttemptOutcomeFailed)
	for _, id := range []int64{401, 402} {
		if _, err := database.Exec(`UPDATE jobs SET cli_overrides = ? WHERE id = ?`, distinctGroupA, id); err != nil {
			t.Fatalf("set group on job %d: %v", id, err)
		}
	}
	job := pinnedTestJob(t, database, distinctGroupA)

	onCovered := testLaunchOnMachine(t, database, "vastai", "covered")
	if err := ClaimJobForLaunch(database, job, onCovered); !errors.Is(err, ErrDistinctGroupMachineConflict) {
		t.Fatalf("claim onto a machine a member completed on: err = %v, want ErrDistinctGroupMachineConflict", err)
	}
	onFailed := testLaunchOnMachine(t, database, "vastai", "failed")
	if err := ClaimJobForLaunch(database, job, onFailed); err != nil {
		t.Fatalf("claim onto a machine a member only failed on: %v", err)
	}
}

// RunPod learns the machine only from readback. A reservation may bind before
// create, but the launch is not accepted until readback shows a machine no
// other member holds.
func TestDistinctGroupReadbackDecidesUnidentifiedReservation(t *testing.T) {
	database := setupTestDB(t)
	holder := pinnedTestJob(t, database, distinctGroupA)
	held := testLaunchOnMachine(t, database, "runpod", "machine-9")
	if err := ClaimJobForLaunch(database, holder, held); err != nil {
		t.Fatalf("holder claim: %v", err)
	}

	job := pinnedTestJob(t, database, distinctGroupA)
	pod := pendingLaunchOnMachine(t, database, "runpod", "")
	if err := ClaimJobForLaunch(database, job, pod); err != nil {
		t.Fatalf("pre-create reservation awaiting readback: %v", err)
	}
	if err := VerifyDistinctGroupLaunch(context.Background(), database, pod); !errors.Is(err, ErrDistinctGroupMachineUnknown) {
		t.Fatalf("verify before readback: err = %v, want ErrDistinctGroupMachineUnknown", err)
	}
	if err := UpdateLaunchInstanceMetadata(database, pod, &cloud.Instance{MachineID: "machine-9"}); err != nil {
		t.Fatalf("record readback: %v", err)
	}
	err := VerifyDistinctGroupLaunch(context.Background(), database, pod)
	var violation *DistinctGroupViolation
	if !errors.Is(err, ErrDistinctGroupMachineConflict) || !errors.As(err, &violation) {
		t.Fatalf("verify after readback onto held machine: err = %v, want conflict", err)
	}
	if violation.HolderJobID != holder || violation.MachineKey != "runpod/machine-9" {
		t.Fatalf("violation = %+v, want holder %d on runpod/machine-9", violation, holder)
	}

	other := pinnedTestJob(t, database, distinctGroupA)
	freshPod := pendingLaunchOnMachine(t, database, "runpod", "")
	if err := ClaimJobForLaunch(database, other, freshPod); err != nil {
		t.Fatalf("second reservation: %v", err)
	}
	if err := UpdateLaunchInstanceMetadata(database, freshPod, &cloud.Instance{MachineID: "machine-10"}); err != nil {
		t.Fatalf("record readback: %v", err)
	}
	if err := VerifyDistinctGroupLaunch(context.Background(), database, freshPod); err != nil {
		t.Fatalf("verify after readback onto a free machine: %v", err)
	}
}

// A launch failure requeues the same job row for relaunch; its persisted
// group still governs the next placement, and the orphaned attempt on its own
// earlier machine does not block it.
func TestDistinctGroupSurvivesRelaunchRequeue(t *testing.T) {
	database := setupTestDB(t)
	member := pinnedTestJob(t, database, distinctGroupA)
	memberMachine := testLaunchOnMachine(t, database, "vastai", "49863")
	if err := ClaimJobForLaunch(database, member, memberMachine); err != nil {
		t.Fatalf("member claim: %v", err)
	}

	retried := pinnedTestJob(t, database, distinctGroupA)
	firstTry := testLaunchOnMachine(t, database, "vastai", "140870")
	if err := ClaimJobForLaunch(database, retried, firstTry); err != nil {
		t.Fatalf("first attempt claim: %v", err)
	}
	if n, err := ResetLaunchJobs(database, firstTry, AttemptOutcomeOrphaned); err != nil || n != 1 {
		t.Fatalf("ResetLaunchJobs = (%d, %v), want the retried job requeued", n, err)
	}
	if got := boundLaunchID(t, database, retried); got != nil {
		t.Fatalf("requeued job still bound to launch %d", *got)
	}

	again := testLaunchOnMachine(t, database, "vastai", "49863")
	if err := ClaimJobForLaunch(database, retried, again); !errors.Is(err, ErrDistinctGroupMachineConflict) {
		t.Fatalf("retried member onto another member's machine: err = %v, want ErrDistinctGroupMachineConflict", err)
	}
	ownMachine := testLaunchOnMachine(t, database, "vastai", "140870")
	if err := ClaimJobForLaunch(database, retried, ownMachine); err != nil {
		t.Fatalf("retried member onto its own former machine: %v", err)
	}
}

// Jobs without a group, and jobs in other groups, keep ordinary sharing.
func TestDistinctGroupLeavesOtherJobsSharing(t *testing.T) {
	database := setupTestDB(t)
	member := pinnedTestJob(t, database, distinctGroupA)
	ungrouped := pinnedTestJob(t, database, `{"gpu":"rtx4090"}`)
	otherGroup := pinnedTestJob(t, database, `{"distinct_group":"exp596/target-b"}`)
	rentalA := testLaunchOnMachine(t, database, "vastai", "49863")
	rentalB := testLaunchOnMachine(t, database, "vastai", "49863")

	if err := ClaimJobForLaunch(database, member, rentalA); err != nil {
		t.Fatalf("member claim: %v", err)
	}
	if err := ClaimJobForLaunch(database, ungrouped, rentalB); err != nil {
		t.Fatalf("ungrouped job refused a shared machine: %v", err)
	}
	if err := ClaimJobForLaunch(database, otherGroup, rentalA); err != nil {
		t.Fatalf("another group's job refused a shared machine: %v", err)
	}
}

func TestDistinctGroupObserversCancelBeforePoolRelease(t *testing.T) {
	queries := []struct {
		name string
		run  func(context.Context, *sql.DB, int64) error
	}{
		{"held-machines", func(ctx context.Context, database *sql.DB, _ int64) error {
			_, err := DistinctGroupHeldMachineKeys(ctx, database, "exp596/target-a", 0)
			return err
		}},
		{"machine-holders", func(ctx context.Context, database *sql.DB, _ int64) error {
			_, err := DistinctGroupHoldersOnMachine(ctx, database, "vastai", "49863")
			return err
		}},
		{"readback-verification", func(ctx context.Context, database *sql.DB, launchID int64) error {
			return VerifyDistinctGroupLaunch(ctx, database, launchID)
		}},
	}
	for _, query := range queries {
		t.Run(query.name, func(t *testing.T) {
			database := setupTestDB(t)
			database.SetMaxOpenConns(1)
			holder := pinnedTestJob(t, database, distinctGroupA)
			launchID := testLaunchOnMachine(t, database, "vastai", "49863")
			if err := ClaimJobForLaunch(database, holder, launchID); err != nil {
				t.Fatal(err)
			}
			conn, err := database.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			var releaseOnce sync.Once
			release := func() {
				releaseOnce.Do(func() {
					if err := conn.Close(); err != nil {
						t.Errorf("release pool connection: %v", err)
					}
				})
			}
			t.Cleanup(release)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			baseline := database.Stats().WaitCount
			done := make(chan error, 1)
			go func() { done <- query.run(ctx, database, launchID) }()
			deadline := time.Now().Add(10 * time.Second)
			for database.Stats().WaitCount == baseline {
				if time.Now().After(deadline) {
					t.Fatal("query never entered the held pool")
				}
				time.Sleep(2 * time.Millisecond)
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("query error = %v, want owning cancellation", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("query did not retire while the sole connection remained held")
			}
			release()
			held, err := DistinctGroupHeldMachineKeys(context.Background(), database, "exp596/target-a", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, present := held["vastai/49863"]; !present {
				t.Fatalf("holder lost after canceled observation: %v", held)
			}
		})
	}
}

func TestDistinctGroupHoldersKeepUnknownSeparateFromEmpty(t *testing.T) {
	ctx := context.Background()
	database := setupTestDB(t)
	knownEmpty, err := DistinctGroupHoldersOnMachine(ctx, database, "vastai", "unoccupied")
	if err != nil || knownEmpty == nil || len(knownEmpty) != 0 {
		t.Fatalf("confirmed empty machine = %v, %v", knownEmpty, err)
	}
	if holders, err := DistinctGroupHoldersOnMachine(ctx, nil, "vastai", "unoccupied"); err == nil || holders != nil {
		t.Fatalf("unavailable ledger reported confirmed empty holders: %v, %v", holders, err)
	}
	if holders, err := DistinctGroupHoldersOnMachine(ctx, database, "vastai", ""); !errors.Is(err, ErrDistinctGroupMachineUnknown) || holders != nil {
		t.Fatalf("unidentified machine = %v, %v, want unknown", holders, err)
	}
}
