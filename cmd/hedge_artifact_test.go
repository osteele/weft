package cmd

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2resolve"
	"github.com/spf13/cobra"
)

func setupHedgedArtifactJob(t *testing.T) (*sql.DB, *db.Job, int64) {
	t.Helper()
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "true", "hedged output")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AddJobTag(database, jobID, "hedge-safe"); err != nil {
		t.Fatal(err)
	}
	launches := make([]int64, 2)
	for i := range launches {
		launches[i], err = db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090", CostPerHourCents: 20})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := db.RegisterHedgeCohort(database, launches[0], launches, 2, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateHedgeAttempt(database, jobID, launches[0], launches[0]); err != nil {
		t.Fatal(err)
	}
	sibling, err := db.CreateHedgeAttempt(database, jobID, launches[1], launches[0])
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil || job.LatestRunID == nil {
		t.Fatalf("get selected job: %+v, %v", job, err)
	}
	return database, job, sibling
}

func TestHedgeRemoteArtifactResolutionRejectsSiblingFallback(t *testing.T) {
	database, job, sibling := setupHedgedArtifactJob(t)
	const rel = "output/result.json"
	selectedKey := r2keys.JobAttemptOutputsPrefix(job.ID, *job.LatestRunID) + rel
	siblingKey := r2keys.JobAttemptOutputsPrefix(job.ID, sibling) + rel
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		siblingKey: []byte("loser"),
		r2keys.JobAttemptOutputsPrefix(job.ID, 0) + rel:    []byte("legacy"),
		r2keys.JobAttemptArtifactManifest(job.ID, sibling): []byte(`{"artifacts":[{"name":"result","path":"output/result.json"}]}`),
	}}
	if _, err := database.Exec(`INSERT INTO attempt_publication_artifacts
		(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
		VALUES (?, 'result', ?, ?, ?, ?, '', 1)`, sibling, rel, db.PublicationStateReady, time.Now().Unix(), siblingKey); err != nil {
		t.Fatal(err)
	}
	resolved, err := resolveJobArtifacts(database, store, job)
	if err != nil || resolved.r2ListErr != nil || len(resolved.rows) != 0 {
		t.Fatalf("missing selected outputs exposed other attempts: %+v, %v", resolved, err)
	}
	if row, ok := directCloudArtifactForToken(database, store, job, "result"); ok {
		t.Fatalf("direct publication lookup exposed sibling: %+v", row)
	}
	if key, err := resolveCloudOutputKey(context.Background(), database, store, job, rel); !errors.Is(err, r2resolve.ErrArtifactMissing) {
		t.Fatalf("missing selected key = %q, %v; want missing, not a sibling key", key, err)
	}
	if _, err := syncCloudJobArtifactsWithStore(database, store, job); !errors.Is(err, artifacts.ErrManifestMissing) {
		t.Fatalf("missing selected manifest = %v; want no sibling manifest", err)
	}

	store.objects[selectedKey] = []byte("selected")
	resolved, err = resolveJobArtifacts(database, store, job)
	if err != nil || resolved.r2ListErr != nil || len(resolved.rows) != 1 || resolved.rows[0].cloudFile.R2Key != selectedKey {
		t.Fatalf("selected output resolution = %+v, %v", resolved, err)
	}
	key, err := resolveCloudOutputKey(context.Background(), database, store, job, rel)
	if err != nil || key != selectedKey {
		t.Fatalf("selected key = %q, %v", key, err)
	}
	if _, err := database.Exec(`INSERT INTO attempt_publication_artifacts
		(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
		VALUES (?, 'result', ?, ?, ?, ?, '', 1)`, *job.LatestRunID, rel, db.PublicationStateReady, time.Now().Unix()-1, selectedKey); err != nil {
		t.Fatal(err)
	}
	row, ok := directCloudArtifactForToken(database, store, job, "result")
	if !ok || row.cloudFile.R2Key != selectedKey {
		t.Fatalf("newer sibling publication displaced selected output: %+v, %v", row, ok)
	}
}

func TestHedgeCloudArtifactCacheSeparatesLateSiblingBytes(t *testing.T) {
	database, job, sibling := setupHedgedArtifactJob(t)
	isolateArtifactStores(t)
	job.Status = db.StatusCompleted
	const rel = "output/result.json"
	selected := *job.LatestRunID
	selectedKey := r2keys.JobAttemptOutputsPrefix(job.ID, selected) + rel
	siblingKey := r2keys.JobAttemptOutputsPrefix(job.ID, sibling) + rel
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		selectedKey: []byte("selected"), siblingKey: []byte("late loser"),
	}}
	for _, item := range []struct {
		runID   int64
		key     string
		payload string
	}{{selected, selectedKey, "selected"}, {sibling, siblingKey, "late loser"}} {
		row := directCloudRow("result", rel, item.key, &item.runID, int64(len(item.payload)), true)
		if err := deliverCloudArtifactAndCache(&cobra.Command{}, database, store, job, row, filepath.Join(t.TempDir(), "result.json")); err != nil {
			t.Fatal(err)
		}
	}
	root := mustArtifactCacheDir(t)
	for _, item := range []struct {
		runID   int64
		payload string
	}{{selected, "selected"}, {sibling, "late loser"}} {
		rows, err := db.ListArtifactsByRun(database, item.runID)
		if err != nil || len(rows) != 1 {
			t.Fatalf("attempt %d cache rows = %+v, %v", item.runID, rows, err)
		}
		data, err := os.ReadFile(filepath.Join(root, rows[0].StoredPath))
		if err != nil || string(data) != item.payload {
			t.Fatalf("attempt %d bytes = %q, %v; want %q", item.runID, data, err, item.payload)
		}
	}
}
