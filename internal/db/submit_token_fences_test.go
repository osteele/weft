package db

import (
	"errors"
	"testing"
	"time"
)

func TestFenceSubmitTokenUnboundAndBound(t *testing.T) {
	database := setupTestDB(t)
	tx, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	jobID, found, err := FenceSubmitToken(tx, "external:unbound", time.Now())
	if err != nil || found || jobID != 0 {
		t.Fatalf("FenceSubmitToken() = (%d,%t,%v)", jobID, found, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	fenced, err := IsSubmitTokenFenced(database, "external:unbound")
	if err != nil || !fenced {
		t.Fatalf("IsSubmitTokenFenced() = (%t,%v)", fenced, err)
	}

	jobID, err = RecordDraftJob(database, "host", "/tmp", "echo", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobSubmitToken(database, jobID, "external:bound"); err != nil {
		t.Fatal(err)
	}
	tx, err = database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	gotID, found, err := FenceSubmitToken(tx, "external:bound", time.Now())
	if err != nil || !found || gotID != jobID {
		t.Fatalf("FenceSubmitToken(bound) = (%d,%t,%v)", gotID, found, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	fenced, err = IsSubmitTokenFenced(database, "external:bound")
	if err != nil || fenced {
		t.Fatalf("bound token unexpectedly fenced: %t, %v", fenced, err)
	}
}

func TestSetJobSubmitTokenRejectsFence(t *testing.T) {
	database := setupTestDB(t)
	if _, err := database.Exec(`INSERT INTO submit_token_fences(token, fenced_at) VALUES (?, ?)`, "external:fenced", time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	jobID, err := RecordDraftJob(database, "host", "/tmp", "echo", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobSubmitToken(database, jobID, "external:fenced"); !errors.Is(err, ErrSubmitTokenFenced) {
		t.Fatalf("SetJobSubmitToken() error = %v, want ErrSubmitTokenFenced", err)
	}
}
