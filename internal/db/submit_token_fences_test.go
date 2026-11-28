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

// TestLookupSubmitTokenStateReadsOneCoherentState covers every ledger state a
// lookup must classify from a single snapshot: absent, bound, fenced with no
// holder, and fenced with a live holder — including after that holder is
// deleted, where the key must stay fenced rather than report a stale bound or
// absent-and-available state.
func TestLookupSubmitTokenStateReadsOneCoherentState(t *testing.T) {
	database := setupTestDB(t)

	state, err := LookupSubmitTokenState(database, "")
	if err != nil {
		t.Fatal(err)
	}
	if state.Found || state.Fenced || state.JobID != 0 {
		t.Fatalf("empty token state = %+v, want the zero state", state)
	}

	state, err = LookupSubmitTokenState(database, "external:absent")
	if err != nil {
		t.Fatal(err)
	}
	if state.Found || state.Fenced || state.JobID != 0 {
		t.Fatalf("absent key state = %+v, want found=false fenced=false", state)
	}

	boundID, err := RecordDraftJob(database, "host", "/tmp", "echo", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobSubmitToken(database, boundID, "external:bound"); err != nil {
		t.Fatal(err)
	}
	state, err = LookupSubmitTokenState(database, "external:bound")
	if err != nil {
		t.Fatal(err)
	}
	if !state.Found || state.Fenced || state.JobID != boundID {
		t.Fatalf("bound key state = %+v, want found job %d unfenced", state, boundID)
	}

	tx, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := FenceSubmitToken(tx, "external:fenced", time.Now()); err != nil || found {
		t.Fatalf("FenceSubmitToken(unbound) = found %t, err %v", found, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	state, err = LookupSubmitTokenState(database, "external:fenced")
	if err != nil {
		t.Fatal(err)
	}
	if state.Found || !state.Fenced || state.JobID != 0 {
		t.Fatalf("fenced key state = %+v, want found=false fenced=true", state)
	}

	heldID, err := RecordDraftJob(database, "host", "/tmp", "echo", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobSubmitToken(database, heldID, "external:held"); err != nil {
		t.Fatal(err)
	}
	tx, err = database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	gotID, found, err := FenceSubmitToken(tx, "external:held", time.Now())
	if err != nil || !found || gotID != heldID {
		t.Fatalf("FenceSubmitToken(held) = (%d,%t,%v), want (%d,true,nil)", gotID, found, err, heldID)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	state, err = LookupSubmitTokenState(database, "external:held")
	if err != nil {
		t.Fatal(err)
	}
	if !state.Found || state.Fenced || state.JobID != heldID {
		t.Fatalf("held key state = %+v, want found job %d unfenced", state, heldID)
	}

	if err := DeleteQueuedJobIfNeverStarted(database, heldID); err != nil {
		t.Fatal(err)
	}
	state, err = LookupSubmitTokenState(database, "external:held")
	if err != nil {
		t.Fatal(err)
	}
	if state.Found || !state.Fenced || state.JobID != 0 {
		t.Fatalf("deleted-holder state = %+v, want found=false fenced=true", state)
	}
}
