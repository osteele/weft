package campaign

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

type cleanupInventoryMockClient struct {
	*cloud.MockClient
	listInstancesForCleanup func() ([]cloud.Instance, error)
}

func (m *cleanupInventoryMockClient) ListInstancesForCleanup() ([]cloud.Instance, error) {
	return m.listInstancesForCleanup()
}

func TestExtractCampaignID(t *testing.T) {
	tests := []struct {
		label string
		want  int64
		ok    bool
	}{
		{"weft/c42", 42, true},
		{"weft-c99", 99, true},
		{"weft/c0", 0, true},
		{"weft/c", 0, false},
		{"other-label", 0, false},
		{"", 0, false},
		{"weft/42", 0, false},
		{"weft-42", 0, false},
	}
	for _, tt := range tests {
		got, ok := extractCampaignID(tt.label)
		if ok != tt.ok || got != tt.want {
			t.Errorf("extractCampaignID(%q) = (%d, %v), want (%d, %v)", tt.label, got, ok, tt.want, tt.ok)
		}
	}
}

func TestSweepOrphanedInstances_UsesCleanupInventoryForRunPodExitedPods(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: string(cloud.ProviderRunpod),
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "pod-exited-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	listAllCalled := false
	var destroyedID string
	mockClient := &cleanupInventoryMockClient{
		MockClient: &cloud.MockClient{
			ProviderVal: cloud.ProviderRunpod,
			ListAllInstancesFunc: func() ([]cloud.Instance, error) {
				listAllCalled = true
				return nil, nil
			},
			DestroyInstanceFunc: func(id string) error {
				destroyedID = id
				return nil
			},
		},
		listInstancesForCleanup: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{
					ProviderID: "pod-exited-123",
					Status:     cloud.ProviderStatusExited,
					Label:      labelForLaunch(instanceID),
				},
			}, nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 1 {
		t.Errorf("destroyed = %d, want 1", destroyed)
	}
	if destroyedID != "pod-exited-123" {
		t.Errorf("destroyed ID = %q, want pod-exited-123", destroyedID)
	}
	if listAllCalled {
		t.Error("ListAllInstances should not be called when cleanup inventory is available")
	}
}

func TestSweepOrphanedInstances_DestroysOrphanFromTerminalCampaign(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a completed campaign
	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusCompleted})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}

	var destroyedIDs []string
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "orphan-1", Status: cloud.ProviderStatusRunning, Label: labelForCampaign(campaignID)},
				{ProviderID: "other-2", Status: cloud.ProviderStatusRunning, Label: "unrelated"},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedIDs = append(destroyedIDs, id)
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 1 {
		t.Errorf("destroyed = %d, want 1", destroyed)
	}
	if len(destroyedIDs) != 1 || destroyedIDs[0] != "orphan-1" {
		t.Errorf("destroyed IDs = %v, want [orphan-1]", destroyedIDs)
	}
}

func TestSweepOrphanedInstances_SkipsActiveCampaignTrackedInstances(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create an active campaign with a tracked instance
	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: &campaignID,
		Status:     db.LaunchStatusRunning,
		Provider:   "vastai",
		GPUSpec:    "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "tracked-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	destroyCalled := false
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "tracked-123", Status: cloud.ProviderStatusRunning, Label: labelForCampaign(campaignID)},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyCalled = true
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 0 {
		t.Errorf("destroyed = %d, want 0", destroyed)
	}
	if destroyCalled {
		t.Error("DestroyInstance should not be called for tracked instances")
	}
}

func TestSweepOrphanedInstances_DestroysUntrackedInActiveCampaign(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create an active campaign but the provider instance is NOT in the DB
	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}

	var destroyedID string
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "ghost-999", Status: cloud.ProviderStatusRunning, Label: labelForCampaign(campaignID)},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedID = id
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 1 {
		t.Errorf("destroyed = %d, want 1", destroyed)
	}
	if destroyedID != "ghost-999" {
		t.Errorf("destroyed ID = %q, want ghost-999", destroyedID)
	}
}

func TestSweepOrphanedInstances_SkipsUnlabeledInstances(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	destroyCalled := false
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "unlabeled-1", Status: cloud.ProviderStatusRunning, Label: ""},
				{ProviderID: "other-2", Status: cloud.ProviderStatusRunning, Label: "my-personal-instance"},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyCalled = true
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 0 {
		t.Errorf("destroyed = %d, want 0", destroyed)
	}
	if destroyCalled {
		t.Error("DestroyInstance should not be called for unlabeled instances")
	}
}

func TestSweepOrphanedInstances_SkipsDestroyedProviderInstances(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusCompleted})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}

	destroyCalled := false
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "dead-1", Status: cloud.ProviderStatusDestroyed, Label: labelForCampaign(campaignID)},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyCalled = true
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 0 {
		t.Errorf("destroyed = %d, want 0", destroyed)
	}
	if destroyCalled {
		t.Error("DestroyInstance should not be called for already-destroyed instances")
	}
}

func TestSweepOrphanedInstances_DestroysStoppedInstances(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Stopped instances still incur disk charges and must be destroyed
	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusCompleted})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}

	var destroyedID string
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "stopped-1", Status: cloud.ProviderStatusStopped, Label: labelForCampaign(campaignID)},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedID = id
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 1 {
		t.Errorf("destroyed = %d, want 1", destroyed)
	}
	if destroyedID != "stopped-1" {
		t.Errorf("destroyed ID = %q, want stopped-1", destroyedID)
	}
}

func TestSweepOrphanedInstances_NoCampaignInDB(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Campaign ID 999 does not exist in DB
	var destroyedID string
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "stale-1", Status: cloud.ProviderStatusRunning, Label: "weft/c999"},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedID = id
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 1 {
		t.Errorf("destroyed = %d, want 1", destroyed)
	}
	if destroyedID != "stale-1" {
		t.Errorf("destroyed ID = %q, want stale-1", destroyedID)
	}
}

func TestIsWeftInstance(t *testing.T) {
	tests := []struct {
		label string
		want  bool
	}{
		{"weft/c42", true},
		{"weft/i99", true},
		{"weft/anything", true},
		{"weft-c42", true},
		{"weft-i99", true},
		{"", false},
		{"other-label", false},
		{"my-weft/c1", false},
	}
	for _, tt := range tests {
		if got := isWeftInstance(tt.label); got != tt.want {
			t.Errorf("isWeftInstance(%q) = %v, want %v", tt.label, got, tt.want)
		}
	}
}

func TestSweepOrphanedInstances_DestroysNonCampaignWeftInstance(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a terminal launch with weft/i label (no campaign)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_3060",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "adhoc-555"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	var destroyedID string
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "adhoc-555", Status: cloud.ProviderStatusExited, Label: labelForLaunch(instanceID)},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedID = id
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 1 {
		t.Errorf("destroyed = %d, want 1", destroyed)
	}
	if destroyedID != "adhoc-555" {
		t.Errorf("destroyed ID = %q, want adhoc-555", destroyedID)
	}
}

func TestSweepOrphanedInstances_SkipsNonCampaignWeftInstanceStillRunning(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create a running launch with weft/i label
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_3060",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "active-777"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	destroyCalled := false
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "active-777", Status: cloud.ProviderStatusRunning, Label: labelForLaunch(instanceID)},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyCalled = true
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 0 {
		t.Errorf("destroyed = %d, want 0", destroyed)
	}
	if destroyCalled {
		t.Error("DestroyInstance should not be called for running non-campaign instances")
	}
}

func TestSweepOrphanedInstances_DestroysTrackedTerminalInActiveCampaign(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Create an active campaign with a tracked but terminal instance
	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: &campaignID,
		Status:     db.LaunchStatusFailed,
		Provider:   "vastai",
		GPUSpec:    "RTX_3060",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "zombie-333"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	var destroyedID string
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "zombie-333", Status: cloud.ProviderStatusExited, Label: labelForCampaign(campaignID)},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedID = id
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 1 {
		t.Errorf("destroyed = %d, want 1", destroyed)
	}
	if destroyedID != "zombie-333" {
		t.Errorf("destroyed ID = %q, want zombie-333", destroyedID)
	}
}

func labelForCampaign(id int64) string {
	return "weft/c" + strconv.FormatInt(id, 10)
}

func labelForLaunch(id int64) string {
	return "weft/i" + strconv.FormatInt(id, 10)
}

func TestSweepStalePlannedLaunches_ReapsOldPlanned(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID:         &campaignID,
		Status:             db.LaunchStatusPlanned,
		Provider:           string(cloud.ProviderVastai),
		GPUSpec:            "donor",
		ProviderInstanceID: "",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	// CreateLaunch stamps created_at = now; age it past the threshold.
	old := time.Now().Add(-48 * time.Hour).Unix()
	if _, err := database.Exec(`UPDATE launches SET created_at = ? WHERE id = ?`, old, launchID); err != nil {
		t.Fatalf("age launch: %v", err)
	}

	reaped, err := SweepStalePlannedLaunches(database)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if reaped != 1 {
		t.Fatalf("reaped = %d, want 1", reaped)
	}

	got, err := db.GetLaunch(database, launchID)
	if err != nil {
		t.Fatalf("get launch: %v", err)
	}
	if got.Status != db.LaunchStatusCancelled {
		t.Errorf("status = %q, want %q", got.Status, db.LaunchStatusCancelled)
	}
	if got.TerminationReason != db.TerminationReasonCancelled {
		t.Errorf("termination_reason = %q, want %q", got.TerminationReason, db.TerminationReasonCancelled)
	}
	if !strings.Contains(got.TerminationDetail, "reaped") {
		t.Errorf("termination_detail = %q, want it to mention 'reaped'", got.TerminationDetail)
	}
}

func TestSweepStalePlannedLaunches_SkipsFreshPlanned(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}
	recent := time.Now().Add(-1 * time.Minute).Unix()
	launchID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: &campaignID,
		Status:     db.LaunchStatusPlanned,
		Provider:   string(cloud.ProviderVastai),
		CreatedAt:  recent,
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}

	reaped, err := SweepStalePlannedLaunches(database)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if reaped != 0 {
		t.Fatalf("reaped = %d, want 0", reaped)
	}

	got, err := db.GetLaunch(database, launchID)
	if err != nil {
		t.Fatalf("get launch: %v", err)
	}
	if got.Status != db.LaunchStatusPlanned {
		t.Errorf("status = %q, want still planned", got.Status)
	}
}

// TestSweepStalePlannedLaunches_SkipsPlannedWithProviderID — a row with
// a stamped provider_instance_id may still have a billable instance and
// belongs to the orphan sweep, not the planned reaper.
func TestSweepStalePlannedLaunches_SkipsPlannedWithProviderID(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: &campaignID,
		Status:     db.LaunchStatusPlanned,
		Provider:   string(cloud.ProviderVastai),
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, launchID, "12345"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	old := time.Now().Add(-48 * time.Hour).Unix()
	if _, err := database.Exec(`UPDATE launches SET created_at = ? WHERE id = ?`, old, launchID); err != nil {
		t.Fatalf("age launch: %v", err)
	}

	reaped, err := SweepStalePlannedLaunches(database)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if reaped != 0 {
		t.Fatalf("reaped = %d, want 0 (provider ID is set)", reaped)
	}
}

// Regression for the create window: between CreateInstance returning at
// the provider and SetLaunchProviderID recording the ID, a weft-labeled
// instance exists with no matching provider ID in the DB. A concurrent
// session's sweep must not destroy it while the labeled launch is live
// with no provider ID recorded (the create is still in flight).
func TestSweepOrphanedInstances_SkipsInstanceLabelCreateInFlight(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusLaunching,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}

	destroyCalled := false
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "midcreate-1", Status: cloud.ProviderStatusRunning, Label: labelForLaunch(launchID)},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyCalled = true
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 0 || destroyCalled {
		t.Fatalf("destroyed = %d (called=%v), want 0 while the labeled launch's create is in flight", destroyed, destroyCalled)
	}
}

// Once the labeled launch is bound to a different provider instance, an
// unrecorded sibling with the same label is an abandoned duplicate from a
// create retry and is reaped.
func TestSweepOrphanedInstances_DestroysDuplicateFromCreateRetry(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, launchID, "kept-1"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	var destroyedID string
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "kept-1", Status: cloud.ProviderStatusRunning, Label: labelForLaunch(launchID)},
				{ProviderID: "duplicate-2", Status: cloud.ProviderStatusRunning, Label: labelForLaunch(launchID)},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedID = id
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 1 || destroyedID != "duplicate-2" {
		t.Fatalf("destroyed = %d id=%q, want 1 duplicate-2 (kept-1 must survive)", destroyed, destroyedID)
	}
}

// Campaign labels don't identify the owning launch, so the sweep defers
// destroying an unrecorded campaign-labeled instance while ANY launch in
// that campaign could still be mid-create (planned/launching with no
// provider ID). Once no create is in flight, the destroy proceeds.
func TestSweepOrphanedInstances_CampaignLabelDefersWhileCreateInFlight(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: &campaignID,
		Status:     db.LaunchStatusLaunching,
		Provider:   "vastai",
		GPUSpec:    "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}

	var destroyedIDs []string
	mockClient := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{ProviderID: "campaign-ghost-1", Status: cloud.ProviderStatusRunning, Label: labelForCampaign(campaignID)},
			}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyedIDs = append(destroyedIDs, id)
			return nil
		},
	}

	destroyed, err := SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if destroyed != 0 || len(destroyedIDs) != 0 {
		t.Fatalf("destroyed = %d %v, want 0 while a campaign launch's create is in flight", destroyed, destroyedIDs)
	}

	// The in-flight launch records its provider ID — no create in flight
	// remains, so the unrecorded instance is now a genuine orphan.
	if err := db.SetLaunchProviderID(database, launchID, "recorded-1"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	destroyed, err = SweepOrphanedInstances(context.Background(), database, []cloud.Client{mockClient})
	if err != nil {
		t.Fatalf("second sweep: %v", err)
	}
	if destroyed != 1 || len(destroyedIDs) != 1 || destroyedIDs[0] != "campaign-ghost-1" {
		t.Fatalf("destroyed = %d %v, want [campaign-ghost-1] once no create is in flight", destroyed, destroyedIDs)
	}
}

func TestLaunchProviderLabel_RoundTripsThroughExtractLaunchID(t *testing.T) {
	label := launchProviderLabel(42)
	if !isWeftInstance(label) {
		t.Fatalf("label %q must carry the weft prefix the sweep filters on", label)
	}
	id, ok := extractLaunchID(label)
	if !ok || id != 42 {
		t.Fatalf("extractLaunchID(%q) = (%d, %v), want (42, true)", label, id, ok)
	}
	if _, ok := extractCampaignID(label); ok {
		t.Fatalf("label %q must not parse as a campaign label", label)
	}
}

func TestNeedsProviderDestroyTreatsDeletedStatusesAsGone(t *testing.T) {
	for _, status := range []string{cloud.ProviderStatusDestroyed, cloud.ProviderStatusDead, cloud.ProviderStatusTerminated} {
		if needsProviderDestroy(&cloud.Instance{Status: status}) {
			t.Errorf("needsProviderDestroy(%q) = true, want false", status)
		}
	}
	for _, status := range []string{cloud.ProviderStatusRunning, cloud.ProviderStatusExited} {
		if !needsProviderDestroy(&cloud.Instance{Status: status}) {
			t.Errorf("needsProviderDestroy(%q) = false, want true", status)
		}
	}
}

// An orphan sweep whose pass context has ended starts no provider call.
func TestSweepOrphanedInstancesStartsNoProviderCallAfterContextEnds(t *testing.T) {
	database := setupTestDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			called = true
			return []cloud.Instance{{ProviderID: "1", Label: "weft/i1"}}, nil
		},
		DestroyInstanceFunc: func(string) error { called = true; return nil },
	}
	if _, err := SweepOrphanedInstances(ctx, database, []cloud.Client{client}); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("an orphan sweep contacted the provider after its pass context ended")
	}
}
