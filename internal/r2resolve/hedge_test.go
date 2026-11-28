package r2resolve

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
)

func TestNeedR2KeyHedgedProducerNeverSubstitutesSibling(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "true", "producer")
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
	selected, err := db.CreateHedgeAttempt(database, jobID, launches[0], launches[0])
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := db.CreateHedgeAttempt(database, jobID, launches[1], launches[0])
	if err != nil {
		t.Fatal(err)
	}
	const rel = "output/model.bin"
	selectedKey := r2keys.JobAttemptOutputsPrefix(jobID, selected) + rel
	store := publishedNeedStore{keys: []string{
		r2keys.JobAttemptOutputsPrefix(jobID, sibling) + rel,
		r2keys.JobAttemptOutputsPrefix(jobID, 0) + rel,
	}}
	if key, err := NeedR2Key(context.Background(), store, database, jobID, &selected, rel); !errors.Is(err, ErrArtifactMissing) {
		t.Fatalf("missing selected artifact = %q, %v; want no sibling fallback", key, err)
	}
	store.keys = append(store.keys, selectedKey)
	if key, err := NeedR2Key(context.Background(), store, database, jobID, &selected, rel); err != nil || key != selectedKey {
		t.Fatalf("selected artifact = %q, %v", key, err)
	}
	if _, err := NeedR2Key(context.Background(), store, database, jobID, nil, rel); err == nil {
		t.Fatal("hedged producer with unknown authority must not use legacy output")
	}

	ordinary, err := db.RecordQueued(database, "", t.TempDir(), "true", "ordinary producer")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, ordinary)
	if err != nil {
		t.Fatal(err)
	}
	legacyKey := r2keys.JobAttemptOutputsPrefix(ordinary, 0) + rel
	store.keys = []string{legacyKey}
	if key, err := NeedR2Key(context.Background(), store, database, ordinary, job.LatestRunID, rel); err != nil || key != legacyKey {
		t.Fatalf("ordinary legacy fallback = %q, %v", key, err)
	}
}
