package db

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/dataplane"
)

func TestCheckpointGenericRequeuesRetainDraft(t *testing.T) {
	inTx := func(database *sql.DB, action func(*sql.Tx) error) error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := action(tx); err != nil {
			return err
		}
		return tx.Commit()
	}
	for _, tc := range []struct {
		name string
		run  func(*sql.DB, int64) error
	}{
		{"user cloud requeue", RequeueByID},
		{"manual fresh retry", func(database *sql.DB, id int64) error { return RequeueFreshAttemptByTarget(database, id, "", nil) }},
		{"transactional requeue", func(database *sql.DB, id int64) error {
			return inTx(database, func(tx *sql.Tx) error { return RequeueByIDTx(tx, id) })
		}},
		{"move unplaced", MoveQueuedJobToUnplaced},
		{"move without promotion", func(database *sql.DB, id int64) error {
			return MoveQueuedJobToUnplacedWithReason(database, id, "drained")
		}},
		{"source retry", func(database *sql.DB, id int64) error {
			return inTx(database, func(tx *sql.Tx) error { _, _, err := CreateRetryAttemptNoBudgetResetTx(tx, id, "", nil); return err })
		}},
		{"requested queued", func(database *sql.DB, id int64) error { return SetRequestedStatus(database, id, StatusQueued) }},
		{"pending queued", func(database *sql.DB, id int64) error { return SetPendingStatus(database, id, StatusQueued) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			id, err := RecordQueuedWithGPU(database, "", t.TempDir(), "python main.py", "main", "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE jobs SET requested_status='draft' WHERE id=?`, id); err != nil {
				t.Fatal(err)
			}
			required := dataplane.CheckpointRequirement{InstanceID: launchID, ID: "hold_01", ArtifactSHA256: strings.Repeat("a", 64)}
			if err := BindDraftCheckpointRequirement(t.Context(), database, id, required); err != nil {
				t.Fatal(err)
			}
			if err := SetJobLaunchID(database, id, launchID); err != nil {
				t.Fatal(err)
			}
			ordinary, err := RecordQueuedWithGPU(database, "", t.TempDir(), "python ordinary.py", "ordinary", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := tc.run(database, id); err != nil {
				t.Fatal(err)
			}
			got, err := GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if got.EffectiveStatus() != StatusDraft || got.Metadata == nil || got.Metadata.CheckpointRequirement == nil || *got.Metadata.CheckpointRequirement != required {
				t.Fatalf("generic requeue lost draft or binding: %+v", got)
			}
			unplaced, err := ListUnplacedJobs(t.Context(), database)
			if err != nil {
				t.Fatal(err)
			}
			if len(unplaced) != 1 || unplaced[0].ID != ordinary {
				t.Fatalf("main poisoned placement or unrelated job lost: %+v", unplaced)
			}
			if err := BindDraftCheckpointRequirement(t.Context(), database, id, required); err != nil {
				t.Fatalf("explicit readmission stranded: %v", err)
			}
		})
	}
}
