package db

import (
	"database/sql"
	"errors"
	"testing"
	"time"
)

func TestHedgeLogicalArtifactsNeverSubstituteSiblingBytes(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "", "/tmp/project", "true", "hedge artifact authority")
	if err != nil {
		t.Fatal(err)
	}
	if err := AddJobTag(database, jobID, "hedge-safe"); err != nil {
		t.Fatal(err)
	}
	launches := make([]int64, 2)
	for i := range launches {
		launches[i], err = CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090", CostPerHourCents: 20})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := RegisterHedgeCohort(database, launches[0], launches, 2, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	selected, err := CreateHedgeAttempt(database, jobID, launches[0], launches[0])
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := CreateHedgeAttempt(database, jobID, launches[1], launches[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := UpsertArtifact(database, Artifact{JobID: jobID, JobRunID: &sibling, Name: "result", Path: "output/result.json", StoredPath: "sibling/result.json"}); err != nil {
		t.Fatal(err)
	}
	rows, err := ListArtifactsByJob(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("logical job substituted sibling artifacts: %+v", rows)
	}
	for _, token := range []string{"result", "output/result.json", "result.json"} {
		if art, err := FindArtifactByNameOrPath(database, jobID, token); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("logical lookup %q = %+v, %v; want missing winner artifact", token, art, err)
		}
	}
	history, err := ListArtifactsByRun(database, sibling)
	if err != nil || len(history) != 1 || history[0].StoredPath != "sibling/result.json" {
		t.Fatalf("explicit sibling forensics = %+v, %v", history, err)
	}
	if err := UpsertArtifact(database, Artifact{JobID: jobID, JobRunID: &selected, Name: "result", Path: "output/result.json", StoredPath: "selected/result.json"}); err != nil {
		t.Fatal(err)
	}
	// A late sibling update remains visible only in that attempt's history.
	if err := UpsertArtifact(database, Artifact{JobID: jobID, JobRunID: &sibling, Name: "result", Path: "output/result.json", StoredPath: "sibling/late.json"}); err != nil {
		t.Fatal(err)
	}
	rows, err = ListArtifactsByJob(database, jobID)
	if err != nil || len(rows) != 1 || rows[0].JobRunID == nil || *rows[0].JobRunID != selected || rows[0].StoredPath != "selected/result.json" {
		t.Fatalf("selected logical artifacts = %+v, %v", rows, err)
	}
	art, err := FindArtifactByNameOrPath(database, jobID, "result")
	if err != nil || art == nil || art.StoredPath != "selected/result.json" {
		t.Fatalf("selected logical lookup = %+v, %v", art, err)
	}
}
