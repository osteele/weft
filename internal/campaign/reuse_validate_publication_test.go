package campaign

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/workdir"
)

func TestValidateJobSourceForCloudAdmittedJobDrainsUnderFence(t *testing.T) {
	ctx := context.Background()
	database := setupTestDB(t)
	defer database.Close()
	dir := testProjectDir(t)
	root, err := workdir.CanonicalPath(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(root, "main.py"), 0o644); err != nil {
		t.Fatal(err)
	}
	jobID := recordQueuedFixtureJob(t, database, dir, "echo ok", "validation", "")
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var storedRoot string
	var admission int64
	if err := database.QueryRow(`SELECT j.project_root, a.admission_seq FROM jobs j JOIN publication_job_admissions a ON a.job_id = j.id WHERE j.id = ?`, jobID).Scan(&storedRoot, &admission); err != nil {
		t.Fatal(err)
	}
	if storedRoot != root {
		t.Fatalf("job root = %q, want canonical root %q", storedRoot, root)
	}
	contents, err := os.ReadFile(filepath.Join(root, "main.py"))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(contents)
	base := &db.PublicationFileVector{SHA256: hex.EncodeToString(sum[:]), Mode: "0644"}
	fence, err := db.EstablishPublicationFence(ctx, database, db.PublicationFenceRequest{
		Key: "validate-source", ProjectRoot: root, Paths: []string{"main.py"},
		Change: []db.PublicationPathChange{{Path: "main.py", Base: base, Target: nil}},
		Holder: "holder", Owner: "owner", AuthorizedBy: "test",
	})
	if err != nil {
		t.Fatalf("establish fence: %v", err)
	}
	if admission >= fence.Cutoff || fence.State != db.PublicationFenceStateHeld {
		t.Fatalf("admission = %d, cutoff = %d, fence state = %s; want pre-cutoff job and held fence", admission, fence.Cutoff, fence.State)
	}
	found := false
	for _, active := range fence.Observations.Active {
		if active.JobID == jobID {
			found = true
		}
	}
	if !found {
		t.Fatalf("fence does not observe admitted job %d as active: %+v", jobID, fence.Observations)
	}
	if err := ValidateJobSourceForCloud(ctx, database, job); err != nil {
		t.Fatalf("validate admitted job under fence: %v", err)
	}
	// A prospective job has no admission binding and cannot borrow the
	// earlier job's cutoff, even though it names the same source directory.
	unbound := *job
	unbound.ID = 0
	err = ValidateJobSourceForCloud(ctx, database, &unbound)
	var refusal *db.PublicationFenceRefusalError
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeHeld {
		t.Fatalf("validate unbound job under fence = %v, want scope-held refusal", err)
	}
}
