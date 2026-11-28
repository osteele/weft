package ops

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
)

func TestUnplacedStatusRequestReportsPersistedState(t *testing.T) {
	for _, bound := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkpoint-bound=%v", bound), func(t *testing.T) {
			database := db.SetupTestDB(t)
			id, err := RecordQueuedJob(database, QueueJobParams{WorkingDir: t.TempDir(), Command: "python main.py"})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetRequestedStatus(database, id, db.StatusDraft); err != nil {
				t.Fatal(err)
			}
			if bound {
				required := dataplane.CheckpointRequirement{InstanceID: 731, ID: "hold_01", ArtifactSHA256: strings.Repeat("a", 64)}
				if err := db.BindDraftCheckpointRequirement(context.Background(), database, id, required); err != nil {
					t.Fatal(err)
				}
			}
			job, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			outcome, err := requestJobStatus(database, job, db.StatusQueued, OptionsForMode(TimeoutFast))
			if err != nil {
				t.Fatal(err)
			}
			updated, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			want := db.StatusQueued
			if bound {
				want = db.StatusDraft
			}
			if updated.Status != want || outcome.currentStatus != updated.Status || !outcome.resolved || !outcome.hostAvailable {
				t.Fatalf("persisted=%q reported=%q resolved=%v available=%v; want %q", updated.Status, outcome.currentStatus, outcome.resolved, outcome.hostAvailable, want)
			}
		})
	}
}
