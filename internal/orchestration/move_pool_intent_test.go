package orchestration

import (
	"testing"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placementintent"
)

// Every manual move path opens its intent through openMoveIntent or the bulk
// new-instance opener. Neither may open one that takes a pool-bound job out of
// its original pool, whichever surface asked.
func TestManualMovePathsKeepPoolIntentJobsInsideTheirPool(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "echo move", "pool job")
	if err != nil {
		t.Fatal(err)
	}
	intent := &placementintent.Intent{Mode: "pool", Candidates: []string{"host-alpha", "host-beta"}}
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{HostPlacementIntent: intent}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("reload job: %+v, %v", job, err)
	}

	for _, tc := range []struct {
		name string
		opt  Option
	}{
		{name: "host outside the pool", opt: Option{Kind: OptionKindOnPrem, Host: "host-gamma", Eligible: true}},
		{name: "new rental instance", opt: Option{IsNew: true, Eligible: true}},
		{name: "existing rental instance", opt: Option{InstanceID: 42, Eligible: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := openMoveIntent(database, job, tc.opt); err == nil {
				t.Fatalf("opened move intent %+v for a pool-bound job", got)
			}
			if open, err := db.GetOpenMoveIntent(database, jobID); err != nil || open != nil {
				t.Fatalf("a move intent is open after the refusal: %+v, %v", open, err)
			}
		})
	}

	t.Run("bulk new-instance launch", func(t *testing.T) {
		groups := []campaign.InstanceGroup{{Jobs: []*db.Job{job}}}
		if ids, err := openMoveIntentsForNewInstanceGroups(database, groups, nil); err == nil {
			t.Fatalf("bulk launch opened intents %v for a pool-bound job", ids)
		}
		if open, err := db.GetOpenMoveIntent(database, jobID); err != nil || open != nil {
			t.Fatalf("a move intent is open after the refusal: %+v, %v", open, err)
		}
	})

	t.Run("host inside the pool still moves", func(t *testing.T) {
		got, err := openMoveIntent(database, job, Option{Kind: OptionKindOnPrem, Host: "host-beta", Eligible: true})
		if err != nil || got == nil {
			t.Fatalf("openMoveIntent to a candidate host = %+v, %v", got, err)
		}
	})
}
