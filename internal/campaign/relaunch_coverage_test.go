package campaign

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// attachLatestLaunchToCampaign puts the job's latest launch attempt into a
// new campaign and returns the campaign.
func attachLatestLaunchToCampaign(t *testing.T, database *sql.DB, job *db.Job, c *db.Campaign) *db.Campaign {
	t.Helper()
	c.Status = db.CampaignStatusRunning
	id, err := db.CreateCampaign(database, c)
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}
	attempts, err := db.GetLaunchAttempts(database, job.ID)
	if err != nil || len(attempts) == 0 {
		t.Fatalf("launch attempts = %v, %v", attempts, err)
	}
	if _, err := database.Exec(`UPDATE launches SET campaign_id = ? WHERE id = ?`, id, attempts[len(attempts)-1].LaunchID); err != nil {
		t.Fatalf("attach launch to campaign: %v", err)
	}
	c.ID = id
	return c
}

func TestJobCoverageCampaign(t *testing.T) {
	database := db.SetupTestDB(t)

	fresh, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo fresh", "fresh", "nvidia")
	if err != nil {
		t.Fatal(err)
	}
	freshJob, _ := db.GetJobByID(database, fresh)
	if c, err := JobCoverageCampaign(database, freshJob); err != nil || c != nil {
		t.Fatalf("never-launched job: campaign = %v, err = %v; want nil, nil", c, err)
	}

	plain, _ := reusePassRetryFixture(t, database, 1, time.Now().Add(-10*time.Minute))
	attachLatestLaunchToCampaign(t, database, plain, &db.Campaign{})
	if c, err := JobCoverageCampaign(database, plain); err != nil || c != nil {
		t.Fatalf("plain campaign: campaign = %v, err = %v; want nil, nil", c, err)
	}

	coverage, _ := reusePassRetryFixture(t, database, 1, time.Now().Add(-10*time.Minute))
	want := attachLatestLaunchToCampaign(t, database, coverage, &db.Campaign{DistinctMachines: true})
	c, err := JobCoverageCampaign(database, coverage)
	if err != nil || c == nil || c.ID != want.ID {
		t.Fatalf("coverage campaign = %v, err = %v; want batch %d", c, err, want.ID)
	}
}

// wb187: wj9727's distinct-machines launch failed OnStart and reset the job
// to queued; the next pass queued it on wi8061 behind wj9726, a sibling
// datapoint. A coverage job must never be reuse-placed.
func TestRelaunchOrphanedJobs_CoverageJobIsNotReusePlaced(t *testing.T) {
	database := db.SetupTestDB(t)
	job, submitted := reusePassRetryFixture(t, database, 1, time.Now().Add(-10*time.Minute))
	attachLatestLaunchToCampaign(t, database, job, &db.Campaign{DistinctMachines: true})

	result, err := RelaunchOrphanedJobs(context.Background(), reusePassStubCfg(database))
	if err != nil {
		t.Fatalf("RelaunchOrphanedJobs: %v", err)
	}
	if *submitted != 0 {
		t.Fatalf("submitted = %d, want 0: coverage job was queued on an existing rental", *submitted)
	}
	// With no distinct-capable provider configured, the fresh relaunch
	// cannot proceed and must say so rather than fall back to reuse.
	if reason := result.JobReasons[job.ID]; !strings.Contains(reason, "distinct-machine") {
		t.Fatalf("job reason = %q, want a distinct-machine relaunch reason", reason)
	}
}

// Control for the test above: the same fixture outside a coverage campaign
// IS reuse-placed, so the skip comes from the coverage guard.
func TestRelaunchOrphanedJobs_NonCoverageJobIsReusePlaced(t *testing.T) {
	database := db.SetupTestDB(t)
	job, submitted := reusePassRetryFixture(t, database, 1, time.Now().Add(-10*time.Minute))
	attachLatestLaunchToCampaign(t, database, job, &db.Campaign{})

	if _, err := RelaunchOrphanedJobs(context.Background(), reusePassStubCfg(database)); err != nil {
		t.Fatalf("RelaunchOrphanedJobs: %v", err)
	}
	if *submitted != 1 {
		t.Fatalf("submitted = %d, want 1", *submitted)
	}
}

// Every reuse path (autopilot fill, host-sync worker, explicit submit,
// relaunch) funnels through validateJobsFitReusableInstance.
func TestValidateJobsFitReusableInstance_RejectsCoverageJob(t *testing.T) {
	database := db.SetupTestDB(t)
	job, _ := reusePassRetryFixture(t, database, 1, time.Now().Add(-10*time.Minute))
	attachLatestLaunchToCampaign(t, database, job, &db.Campaign{DistinctMachines: true})
	inst := &db.Launch{ID: 1, Status: db.LaunchStatusRunning, Provider: "vastai"}

	err := validateJobsFitReusableInstance(context.Background(), database, inst, []*db.Job{job}, nil)
	if !errors.Is(err, ErrCoverageJobNotReusable) {
		t.Fatalf("err = %v, want ErrCoverageJobNotReusable", err)
	}
}

func TestApplyCoverageExclusions(t *testing.T) {
	database := db.SetupTestDB(t)
	c := &db.Campaign{Status: db.CampaignStatusRunning, DistinctMachines: true, AvoidMachines: []string{"55693"}}
	id, err := db.CreateCampaign(database, c)
	if err != nil {
		t.Fatal(err)
	}
	c.ID = id
	cfg := RelaunchConfig{Database: database, coverageCampaign: c}

	vast := func(machine string) cloud.Offer {
		return cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "o" + machine, MachineID: machine}
	}
	raw := []GroupRawOffers{
		{Offers: []cloud.Offer{vast("55693"), vast("123712"), vast(""), {Provider: cloud.ProviderRunpod, ProviderID: "rp"}}},
		{Offers: []cloud.Offer{vast("55693")}},
	}
	if err := applyCoverageExclusions(cfg, raw); err != nil {
		t.Fatal(err)
	}
	var kept []string
	for _, o := range raw[0].Offers {
		kept = append(kept, string(o.Provider)+"/"+o.MachineID)
	}
	if got := strings.Join(kept, ","); got != "vastai/123712,runpod/" {
		t.Fatalf("kept = %s, want vastai/123712,runpod/ (avoided and unidentified vast offers dropped)", got)
	}
	if !errors.Is(raw[1].Err, ErrDistinctMachinesExhausted) {
		t.Fatalf("exhausted group err = %v, want ErrDistinctMachinesExhausted", raw[1].Err)
	}

	untouched := []GroupRawOffers{{Offers: []cloud.Offer{vast("55693")}}}
	if err := applyCoverageExclusions(RelaunchConfig{Database: database}, untouched); err != nil || len(untouched[0].Offers) != 1 {
		t.Fatalf("non-coverage pass changed offers: %v, %v", untouched[0].Offers, err)
	}
}
