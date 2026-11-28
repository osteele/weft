package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/queueblock"
	"github.com/osteele/weft/internal/ssh"
)

func TestJobListCachedModelsPreserveLedgerStatus(t *testing.T) {
	restoreListFlags(t)
	listAll, listAllHosts, listLimit = true, true, 0
	database := db.SetupTestDB(t)
	id, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "cached queue fixture")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ssh.SetRunner(func(string, string) (string, string, error) {
		return fmt.Sprintf("RUNNER:yes\nBLOCKED:%d:runner admission denied\n", id), "", nil
	}))

	assertQueued := func(name string, model *jobListView) {
		t.Helper()
		for _, job := range model.Jobs {
			if job.ID != id {
				continue
			}
			if state := queueblock.Display(job, nil); state.Status != db.StatusQueued || state.Blocked {
				t.Errorf("%s cached display = %+v, want ledger status queued without a live blocker", name, state)
			}
			return
		}
		t.Errorf("%s omitted queued fixture %d", name, id)
	}

	model, err := buildJobListModel(database, nil)
	if err != nil {
		t.Fatal(err)
	}
	assertQueued("plain list model", model)

	payload, err := produceJobsIndexSection(context.Background(), edgeViewDeps{DB: database})
	if err != nil {
		t.Fatal(err)
	}
	var published jobListView
	if err := json.Unmarshal(payload, &published); err != nil {
		t.Fatal(err)
	}
	assertQueued("published view", &published)
}
