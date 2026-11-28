package campaign

import (
	"context"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
)

func TestCheckpointRequirementSurvivesDraftAndBlocksOrdinaryReuse(t *testing.T) {
	database := db.SetupTestDB(t)
	id, err := ops.RecordQueuedJob(database, ops.QueueJobParams{WorkingDir: t.TempDir(), Command: "echo never", Tags: []string{"benchmark", "rental"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = 'draft', job_metadata = '{"owner_note":"preserve"}' WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	var before int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, id).Scan(&before); err != nil {
		t.Fatal(err)
	}
	required := dataplane.CheckpointRequirement{InstanceID: 731, ID: "hold_01", ArtifactSHA256: strings.Repeat("a", 64)}
	for i := 0; i < 2; i++ {
		if err := db.BindDraftCheckpointRequirement(context.Background(), database, id, required); err != nil {
			t.Fatal(err)
		}
	}
	other := required
	other.InstanceID++
	if err := db.BindDraftCheckpointRequirement(context.Background(), database, id, other); err == nil {
		t.Fatal("checkpoint ownership was rebound")
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusDraft || job.Metadata == nil || job.Metadata.CheckpointRequirement == nil || *job.Metadata.CheckpointRequirement != required {
		t.Fatalf("binding changed draft semantics: %+v", job)
	}
	if err := validateJobSourceForCheckpoint(job, nil); err == nil || !strings.Contains(err.Error(), "ordinary placement is forbidden") {
		t.Fatalf("ordinary reuse did not reject the bound main: %v", err)
	}
	var after int
	var note string
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, id).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.owner_note') FROM jobs WHERE id = ?`, id).Scan(&note); err != nil {
		t.Fatal(err)
	}
	if before != after || note != "preserve" {
		t.Fatalf("binding rewrote execution or unrelated metadata: attempts %d -> %d, note=%q", before, after, note)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = NULL WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	if err := db.BindDraftCheckpointRequirement(context.Background(), database, id, required); err == nil {
		t.Fatal("non-draft main accepted a checkpoint binding")
	}
}
