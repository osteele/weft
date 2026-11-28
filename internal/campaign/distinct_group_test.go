package campaign

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/placement"
)

// These pin the planner and launch side of `weft run --distinct-group KEY`:
// what execution units, offers, reusable rentals and RunPod readbacks a
// grouped job can end up on.

const testDistinctGroup = "exp596/target-a"

func groupedJob(id int64, group string) *db.Job {
	return &db.Job{
		ID: id, Status: db.StatusQueued, GPUClass: "a100",
		CLIResourceOverrides: &db.CLIResourceOverrides{DistinctGroup: group},
	}
}

func unitHolding(groups []InstanceGroup, jobID int64) int {
	for i, group := range groups {
		for _, job := range group.Jobs {
			if job != nil && job.ID == jobID {
				return i
			}
		}
	}
	return -1
}

// Members of one group never form one execution unit — not as a sequential
// group, a merged candidate, or GPU slots of one rental — while ungrouped jobs
// keep their ordinary sharing.
func TestDistinctGroupMembersNeverShareAnExecutionUnit(t *testing.T) {
	first, second := groupedJob(1, testDistinctGroup), groupedJob(2, testDistinctGroup)
	plainA := &db.Job{ID: 3, Status: db.StatusQueued, GPUClass: "a100"}
	plainB := &db.Job{ID: 4, Status: db.StatusQueued, GPUClass: "a100"}

	groups := GroupByGPUSupremum([]*db.Job{first, second, plainA, plainB})
	if unitHolding(groups, 1) == unitHolding(groups, 2) {
		t.Fatalf("grouping put both members of %q in unit %d", testDistinctGroup, unitHolding(groups, 1))
	}
	if unitHolding(groups, 3) != unitHolding(groups, 4) {
		t.Fatalf("ungrouped jobs 3 and 4 lost their shared unit: %d vs %d", unitHolding(groups, 3), unitHolding(groups, 4))
	}

	merged := MergeCompatibleGroups([]InstanceGroup{
		{GPUClass: "NVIDIA", GPUMemGB: 20, Jobs: []*db.Job{first}},
		{GPUClass: "NVIDIA", GPUMemGB: 20, Jobs: []*db.Job{second}},
		{GPUClass: "NVIDIA", GPUMemGB: 20, Jobs: []*db.Job{plainA}},
	})
	if unitHolding(merged, 1) == unitHolding(merged, 2) {
		t.Fatal("merged candidate put both members on one rental")
	}
	if len(merged) != 2 {
		t.Fatalf("merged into %d units, want 2 (one member absorbs the ungrouped job)", len(merged))
	}

	packed, err := PackSingleGPUJobs([]InstanceGroup{
		{GPUClass: "A40", NumGPUs: 1, GPUMemGB: 48, Jobs: []*db.Job{{ID: 1, CLIResourceOverrides: first.CLIResourceOverrides}, {ID: 2, CLIResourceOverrides: second.CLIResourceOverrides}}},
		{GPUClass: "A40", NumGPUs: 1, GPUMemGB: 48, Jobs: []*db.Job{{ID: 3}, {ID: 4}}},
	}, nil)
	if err != nil {
		t.Fatalf("PackSingleGPUJobs: %v", err)
	}
	for _, unit := range packed {
		ids := []int64{unit.Jobs[0].ID, unit.Jobs[1].ID}
		slices.Sort(ids)
		switch {
		case ids[0] == 1 && unit.SlotGPUs:
			t.Fatal("members packed into GPU slots of one rental")
		case ids[0] == 3 && !unit.SlotGPUs:
			t.Fatal("ungrouped single-GPU jobs lost slot packing")
		}
	}

	split, changed := splitDistinctGroupPairs([]InstanceGroup{{GPUClass: "A100", Jobs: []*db.Job{first, second}}})
	if !changed || len(split) != 2 || unitHolding(split, 1) == unitHolding(split, 2) {
		t.Fatalf("plan shaping left a paired unit: changed=%v units=%d", changed, len(split))
	}
}

func recordGroupedJob(t *testing.T, database *sql.DB, group string) *db.Job {
	t.Helper()
	jobID, err := db.RecordQueued(database, "", "/tmp", "python session.py", "distinct group member")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if group != "" {
		if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{DistinctGroup: group}); err != nil {
			t.Fatalf("SetJobCLIResourceOverrides: %v", err)
		}
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: %+v %v", job, err)
	}
	return job
}

func runningLaunchOn(t *testing.T, database *sql.DB, provider, machineID string) *db.Launch {
	t.Helper()
	id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: provider, MachineID: machineID, GPUSpec: "A100"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	launch, err := db.GetLaunch(database, id)
	if err != nil || launch == nil {
		t.Fatalf("GetLaunch: %+v %v", launch, err)
	}
	return launch
}

func offerKeys(offers []cloud.Offer) []string {
	keys := make([]string, 0, len(offers))
	for _, offer := range offers {
		keys = append(keys, string(offer.Provider)+"/"+offer.MachineID)
	}
	slices.Sort(keys)
	return keys
}

// Fresh offers for a grouped unit exclude the machine another member holds
// and every offer without a machine identity; the same raw id under another
// provider stays eligible, and an ungrouped unit sees the market unchanged.
func TestDistinctGroupOfferBlocksExcludeHeldAndUnidentifiedMachines(t *testing.T) {
	database := setupTestDB(t)
	holder := recordGroupedJob(t, database, testDistinctGroup)
	if err := db.ClaimJobForLaunch(database, holder.ID, runningLaunchOn(t, database, "vastai", "49863").ID); err != nil {
		t.Fatalf("holder claim: %v", err)
	}
	candidate := recordGroupedJob(t, database, testDistinctGroup)
	ungrouped := recordGroupedJob(t, database, "")

	market := []cloud.Offer{
		{Provider: cloud.ProviderVastai, ProviderID: "o-held", MachineID: "49863"},
		{Provider: cloud.ProviderVastai, ProviderID: "o-free", MachineID: "140870"},
		{Provider: cloud.ProviderRunpod, ProviderID: "o-runpod-same-raw", MachineID: "49863"},
		{Provider: cloud.ProviderRunpod, ProviderID: "NVIDIA A100"},
	}
	raw := applyDistinctGroupMachineBlocks(context.Background(), database, []GroupRawOffers{
		{Group: InstanceGroup{Jobs: []*db.Job{candidate}}, Offers: market},
		{Group: InstanceGroup{Jobs: []*db.Job{ungrouped}}, Offers: market},
	})
	if raw[0].Err != nil {
		t.Fatalf("grouped unit err = %v", raw[0].Err)
	}
	if got, want := offerKeys(raw[0].Offers), []string{"runpod/49863", "vastai/140870"}; !slices.Equal(got, want) {
		t.Fatalf("grouped unit offers = %v, want %v", got, want)
	}
	if len(raw[1].Offers) != len(market) || raw[1].Err != nil {
		t.Fatalf("ungrouped unit offers = %d err=%v, want the full market", len(raw[1].Offers), raw[1].Err)
	}

	exhausted := applyDistinctGroupMachineBlocks(context.Background(), database, []GroupRawOffers{{
		Group:  InstanceGroup{Jobs: []*db.Job{candidate}},
		Offers: []cloud.Offer{market[0], market[3]},
	}})
	if !errors.Is(exhausted[0].Err, ErrDistinctGroupUnsatisfied) || len(exhausted[0].Offers) != 0 {
		t.Fatalf("only held/unidentified offers: err=%v offers=%d, want ErrDistinctGroupUnsatisfied blocker", exhausted[0].Err, len(exhausted[0].Offers))
	}
	if !strings.Contains(exhausted[0].Err.Error(), testDistinctGroup) {
		t.Fatalf("blocker %q does not name the group", exhausted[0].Err)
	}
}

// Reuse: a rental on a member's machine, one whose machine is unknown, and
// one whose holders were never read are refused for a grouped job; ordinary
// jobs are not affected by the group.
func TestDistinctGroupReuseRefusesHeldOrUnverifiedMachines(t *testing.T) {
	database := setupTestDB(t)
	holder := recordGroupedJob(t, database, testDistinctGroup)
	if err := db.ClaimJobForLaunch(database, holder.ID, runningLaunchOn(t, database, "vastai", "49863").ID); err != nil {
		t.Fatalf("holder claim: %v", err)
	}
	candidate := recordGroupedJob(t, database, testDistinctGroup)
	ungrouped := recordGroupedJob(t, database, "")

	sameMachine := runningLaunchOn(t, database, "vastai", "49863")
	otherMachine := runningLaunchOn(t, database, "vastai", "140870")
	unidentified := runningLaunchOn(t, database, "runpod", "")
	caps := withDistinctGroupHolders(context.Background(), database, []InstanceCapacity{
		{Instance: sameMachine}, {Instance: otherMachine}, {Instance: unidentified},
	}, []InstanceGroup{{Jobs: []*db.Job{candidate}}})

	isGroupCode := func(code MismatchCode) bool {
		return code == MismatchDistinctGroup || code == MismatchDistinctGroupUnknown
	}
	if ok, _, code := MatchJobToInstanceDiagnosed(candidate, caps[0]); ok || code != MismatchDistinctGroup {
		t.Fatalf("rental on held machine: ok=%v code=%q, want %q", ok, code, MismatchDistinctGroup)
	}
	if _, _, code := MatchJobToInstanceDiagnosed(candidate, caps[1]); isGroupCode(code) {
		t.Fatalf("rental on a free machine refused by the group: %q", code)
	}
	if ok, _, code := MatchJobToInstanceDiagnosed(candidate, caps[2]); ok || code != MismatchDistinctGroupUnknown {
		t.Fatalf("unidentified rental: ok=%v code=%q, want %q", ok, code, MismatchDistinctGroupUnknown)
	}
	if ok, _, code := MatchJobToInstanceDiagnosed(candidate, InstanceCapacity{Instance: otherMachine}); ok || code != MismatchDistinctGroupUnknown {
		t.Fatalf("rental whose holders were never read: ok=%v code=%q, want %q", ok, code, MismatchDistinctGroupUnknown)
	}
	if _, _, code := MatchJobToInstanceDiagnosed(ungrouped, caps[0]); isGroupCode(code) {
		t.Fatalf("ungrouped job refused by another job's group: %q", code)
	}
}

func insertGroupedLaunchJob(t *testing.T, database *sql.DB, id int64, group string) *db.Job {
	t.Helper()
	overrides := `{"distinct_group":"` + group + `"}`
	if _, err := database.Exec(
		`INSERT INTO jobs (id, working_dir, gpu_class, gpu_mem_gb, command, tombstoned, requested_status, cli_overrides)
		 VALUES (?, '/tmp', 'L4', 24, 'python session.py', 0, 'queued', ?)`,
		id, overrides,
	); err != nil {
		t.Fatalf("insert job %d: %v", id, err)
	}
	return &db.Job{ID: id, Status: db.StatusQueued, Command: "python session.py"}
}

func runpodReadbackClient(createdMachine, readbackMachine, podID string, destroyed *[]string) *cloud.MockClient {
	return &cloud.MockClient{
		ProviderVal: cloud.ProviderRunpod,
		CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
			return &cloud.Instance{ProviderID: podID, Provider: cloud.ProviderRunpod, Status: cloud.ProviderStatusRunning, MachineID: createdMachine}, nil
		},
		ShowInstanceFunc: func(instanceID string) (*cloud.Instance, error) {
			return &cloud.Instance{ProviderID: instanceID, Provider: cloud.ProviderRunpod, Status: cloud.ProviderStatusRunning, MachineID: readbackMachine}, nil
		},
		DestroyInstanceFunc: func(instanceID string) error {
			*destroyed = append(*destroyed, instanceID)
			return nil
		},
	}
}

func launchGroupedRunpod(t *testing.T, database *sql.DB, client cloud.Client, job *db.Job) (int64, error) {
	t.Helper()
	store := newBootstrapTestStore(t, "")
	return LaunchInstance(
		context.Background(),
		client, []cloud.Client{client}, database, nil,
		InstanceGroup{GPUClass: "L4", GPUMemGB: 24, Jobs: []*db.Job{job}},
		cloud.Offer{ProviderID: "L4", Provider: cloud.ProviderRunpod, GPUName: "NVIDIA L4", GPUMemGB: 24},
		LaunchOpts{holdRunpodDriverBlockers: true},
		cloud.R2Config{Bucket: "test", AccountID: "test"},
		cloud.CreateOpts{Image: "nvidia/cuda:12.2-devel-ubuntu22.04"},
		R2Assets{Client: store.client},
		nil,
		func(string) {},
		nil,
	)
}

// RunPod names the machine only on readback. A pod that lands on a machine
// another member holds is cordoned and held (so replacement sampling cannot
// land there again) and the job is released before it can start.
func TestLaunchInstanceRunpodReadbackOntoHeldGroupMachineHoldsBlocker(t *testing.T) {
	database := setupTestDB(t)
	holder := insertGroupedLaunchJob(t, database, 301, testDistinctGroup)
	held := runningLaunchOn(t, database, string(cloud.ProviderRunpod), "machine-9")
	if err := db.ClaimJobForLaunch(database, holder.ID, held.ID); err != nil {
		t.Fatalf("holder claim: %v", err)
	}
	job := insertGroupedLaunchJob(t, database, 302, testDistinctGroup)

	var destroyed []string
	instanceID, err := launchGroupedRunpod(t, database, runpodReadbackClient("", "machine-9", "pod-on-held", &destroyed), job)
	var conflictErr *distinctMachinePostCreateConflictError
	if !errors.As(err, &conflictErr) || !conflictErr.KeepAlive {
		t.Fatalf("err = %v, want a held distinct-group conflict", err)
	}
	if !errors.Is(err, cloud.ErrOfferUnavailable) {
		t.Fatal("conflict is not retryable by the replan loop")
	}
	if len(destroyed) != 0 {
		t.Fatalf("destroyed = %v, want the pod held as a blocker", destroyed)
	}
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil || ci == nil {
		t.Fatalf("GetLaunch: %+v %v", ci, err)
	}
	if !ci.Cordoned || !strings.Contains(ci.CordonReason, testDistinctGroup) || ci.MachineID != "machine-9" {
		t.Fatalf("launch cordoned=%v reason=%q machine=%q, want cordoned on machine-9 naming the group", ci.Cordoned, ci.CordonReason, ci.MachineID)
	}
	reset, err := db.GetJobByID(database, job.ID)
	if err != nil || reset == nil || reset.LaunchID != nil {
		t.Fatalf("job after rejection = %+v (%v), want unbound", reset, err)
	}
	kept, err := db.GetJobByID(database, holder.ID)
	if err != nil || kept == nil || kept.LaunchID == nil || *kept.LaunchID != held.ID {
		t.Fatalf("holder after rejection = %+v (%v), want still on launch %d", kept, err, held.ID)
	}
}

// RunPod REST v2 can create a pod and read it back without any machine id.
// Unknown is not distinct: the pod is destroyed and the job released.
func TestLaunchInstanceRunpodReadbackWithoutMachineRejectsGroupedJob(t *testing.T) {
	database := setupTestDB(t)
	job := insertGroupedLaunchJob(t, database, 311, testDistinctGroup)

	var destroyed []string
	instanceID, err := launchGroupedRunpod(t, database, runpodReadbackClient("", "", "pod-unknown", &destroyed), job)
	var conflictErr *distinctMachinePostCreateConflictError
	if !errors.As(err, &conflictErr) || conflictErr.KeepAlive {
		t.Fatalf("err = %v, want a destroyed unknown-identity rejection", err)
	}
	if len(destroyed) != 1 || destroyed[0] != "pod-unknown" {
		t.Fatalf("destroyed = %v, want pod-unknown", destroyed)
	}
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil || ci == nil || ci.Status != db.LaunchStatusFailed {
		t.Fatalf("launch = %+v (%v), want failed", ci, err)
	}
	reset, err := db.GetJobByID(database, job.ID)
	if err != nil || reset == nil || reset.LaunchID != nil {
		t.Fatalf("job after rejection = %+v (%v), want unbound", reset, err)
	}
}

func TestDistinctGroupReuseSourcePreservesMembershipAndSelfIdentity(t *testing.T) {
	database := db.SetupTestDB(t)
	newRental := func(machine string) int64 {
		t.Helper()
		id, err := createReusableTestLaunch(t, database, &db.Launch{
			Status: db.LaunchStatusRunning, Provider: "vastai", MachineID: machine,
			GPUClass: "nvidia", ResolvedGPUName: "A100", GPUMemGB: 80, NumGPUs: 1, DiskGB: 120,
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	held := newRental("collector-machine-a")
	alias := newRental("collector-machine-a")
	free := newRental("collector-machine-b")
	holder := recordGroupedJob(t, database, testDistinctGroup)
	if err := db.ClaimJobForLaunch(database, holder.ID, held); err != nil {
		t.Fatal(err)
	}
	candidate := recordGroupedJob(t, database, testDistinctGroup)
	source := &ReuseSource{}
	cases := []struct {
		name        string
		constraints placement.Constraints
		want        []int64
	}{
		{"ungrouped control", placement.Constraints{GPUClass: "nvidia"}, []int64{held, alias, free}},
		{"other member excludes every rental on held machine", placement.ConstraintsFromJob(candidate), []int64{free}},
		{"own membership is not a peer exclusion", placement.ConstraintsFromJob(holder), []int64{held, alias, free}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidates, err := source.Collect(t.Context(), database, tc.constraints, nil)
			if err != nil {
				t.Fatal(err)
			}
			var ids []int64
			for _, candidate := range candidates {
				if candidate.Reuse == nil {
					t.Fatalf("non-reuse candidate: %+v", candidate)
				}
				ids = append(ids, candidate.Reuse.InstanceID)
			}
			slices.Sort(ids)
			want := slices.Clone(tc.want)
			slices.Sort(want)
			if !slices.Equal(ids, want) {
				t.Fatalf("eligible reusable instances = %v, want %v", ids, want)
			}
		})
	}
}
