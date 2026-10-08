package ops

import (
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func TestRecordQueuedJobRejectsFencedSubmitToken(t *testing.T) {
	database := db.SetupTestDB(t)
	const token = "fenced-submit-token"
	_, found, err := db.FenceSubmitToken(database, token, time.Now())
	if err != nil {
		t.Fatalf("FenceSubmitToken: %v", err)
	}
	if found {
		t.Fatal("FenceSubmitToken found an unexpected job")
	}

	_, err = RecordQueuedJob(database, QueueJobParams{
		WorkingDir:  "/tmp/project",
		Command:     "true",
		SubmitToken: token,
	})
	if !errors.Is(err, db.ErrSubmitTokenFenced) {
		t.Fatalf("RecordQueuedJob error = %v, want ErrSubmitTokenFenced", err)
	}
	if _, found, err := db.FindJobIDBySubmitToken(database, token); err != nil {
		t.Fatalf("FindJobIDBySubmitToken: %v", err)
	} else if found {
		t.Fatal("fenced submit token was recorded")
	}
}

func TestRecordQueuedJobThenFenceLeavesJobUnfenced(t *testing.T) {
	database := db.SetupTestDB(t)
	const token = "recorded-submit-token"
	jobID, err := RecordQueuedJob(database, QueueJobParams{
		WorkingDir:  "/tmp/project",
		Command:     "true",
		SubmitToken: token,
	})
	if err != nil {
		t.Fatalf("RecordQueuedJob: %v", err)
	}

	gotID, found, err := db.FenceSubmitToken(database, token, time.Now())
	if err != nil {
		t.Fatalf("FenceSubmitToken: %v", err)
	}
	if !found || gotID != jobID {
		t.Fatalf("FenceSubmitToken = %d,%t; want %d,true", gotID, found, jobID)
	}
	fenced, err := db.IsSubmitTokenFenced(database, token)
	if err != nil {
		t.Fatalf("IsSubmitTokenFenced: %v", err)
	}
	if fenced {
		t.Fatal("recorded submit token was fenced")
	}
}

// TestFencedKeyStaysReservedAfterItsReportedJobIsDeleted: a fence that
// reports a provisional job (an --if-online record that loses admission and is
// deleted) must not leave the key free for a later submission.
func TestFencedKeyStaysReservedAfterItsReportedJobIsDeleted(t *testing.T) {
	database := db.SetupTestDB(t)
	const token = "provisional-submit-token"
	params := QueueJobParams{WorkingDir: "/tmp/project", Command: "true", SubmitToken: token}
	provisionalID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob: %v", err)
	}
	if gotID, found, err := db.FenceSubmitToken(database, token, time.Now()); err != nil || !found || gotID != provisionalID {
		t.Fatalf("FenceSubmitToken = %d,%t,%v; want %d,true,nil", gotID, found, err, provisionalID)
	}
	if err := db.DeleteQueuedJobIfNeverStarted(database, provisionalID); err != nil {
		t.Fatalf("DeleteQueuedJobIfNeverStarted: %v", err)
	}

	if _, err := RecordQueuedJob(database, params); !errors.Is(err, db.ErrSubmitTokenFenced) {
		t.Fatalf("resubmission after the reported job was deleted: err = %v, want ErrSubmitTokenFenced", err)
	}
	if _, found, err := db.FindJobIDBySubmitToken(database, token); err != nil || found {
		t.Fatalf("FindJobIDBySubmitToken = found %t, err %v; want no job", found, err)
	}
	if gotID, found, err := db.FenceSubmitToken(database, token, time.Now()); err != nil || found {
		t.Fatalf("re-fence = %d,%t,%v; want no job", gotID, found, err)
	}
	if fenced, err := db.IsSubmitTokenFenced(database, token); err != nil || !fenced {
		t.Fatalf("IsSubmitTokenFenced = %t, %v; want true", fenced, err)
	}
}
