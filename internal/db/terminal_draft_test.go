package db

import (
	"database/sql"
	"errors"
	"reflect"
	"testing"
)

func TestRecordTerminalDraftIntentRefusesUnresolvedCustodyWithoutWrites(t *testing.T) {
	for _, name := range []string{
		"no physical attempt",
		"open attempt",
		"zero end time",
		"bookkeeping cancellation",
		"superseded is not an exit",
		"pending queued control",
		"older uncertain attempt",
		"open move",
		"hidden open move target",
		"open placement",
		"unacknowledged reuse",
		"tombstoned",
		"external backend",
	} {
		t.Run(name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, err := RecordQueued(database, "host-alpha", t.TempDir(), "true", "terminal intent boundary")
			if err != nil {
				t.Fatal(err)
			}
			attemptID, err := GetLatestAttemptID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts
				SET status = ?, queued_at = 90, start_time = 100, end_time = 200, exit_code = 124
				WHERE id = ?`, StatusFailed, attemptID); err != nil {
				t.Fatal(err)
			}
			switch name {
			case "no physical attempt":
				_, err = database.Exec(`DELETE FROM job_attempts WHERE job_id = ?`, jobID)
			case "open attempt":
				_, err = database.Exec(`UPDATE job_attempts SET status = ?, end_time = NULL, exit_code = NULL WHERE id = ?`, StatusRunning, attemptID)
			case "zero end time":
				_, err = database.Exec(`UPDATE job_attempts SET end_time = 0 WHERE id = ?`, attemptID)
			case "bookkeeping cancellation":
				_, err = database.Exec(`UPDATE job_attempts SET status = ?, exit_code = NULL WHERE id = ?`, StatusCanceled, attemptID)
			case "superseded is not an exit":
				_, err = database.Exec(`UPDATE job_attempts SET status = ?, exit_code = NULL, cloud_outcome = ? WHERE id = ?`, StatusCanceled, AttemptOutcomeSuperseded, attemptID)
			case "pending queued control":
				_, err = database.Exec(`UPDATE job_attempts SET pending_status = ? WHERE id = ?`, StatusQueued, attemptID)
			case "older uncertain attempt":
				if _, err := database.Exec(`UPDATE job_attempts SET status = ?, exit_code = NULL WHERE id = ?`, StatusCanceled, attemptID); err != nil {
					t.Fatal(err)
				}
				newID, createErr := CreateAttempt(database, jobID, "host-beta", nil, StatusQueued)
				if createErr != nil {
					t.Fatal(createErr)
				}
				_, err = database.Exec(`UPDATE job_attempts SET status = ?, queued_at = 210, start_time = 220, end_time = 230, exit_code = 124 WHERE id = ?`, StatusFailed, newID)
			case "open move", "hidden open move target":
				// A source-free move can hold fresh queued authority over
				// an ended attempt without treating that history as live.
				if _, err := database.Exec(`UPDATE job_attempts SET cloud_outcome = ? WHERE id = ?`, AttemptOutcomeOrphaned, attemptID); err != nil {
					t.Fatal(err)
				}
				if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusQueued, jobID); err != nil {
					t.Fatal(err)
				}
				intent, createErr := CreateMoveIntent(database, CreateMoveIntentParams{
					JobID: jobID, TargetKind: MoveTargetExisting, TargetHost: "host-beta",
				})
				if createErr != nil || intent.State != MoveIntentStateOpen || intent.SourceAttemptID != nil {
					t.Fatalf("create source-free pending move: intent=%+v error=%v", intent, createErr)
				}
				if name == "hidden open move target" {
					if _, err := CreateMoveTargetAttempt(database, intent.ID, jobID, "host-beta", nil, StatusQueued); err != nil {
						t.Fatal(err)
					}
				}
			case "open placement":
				intent, createErr := CreatePlacementIntent(database, jobID, "private pending placement")
				if createErr != nil || intent.State != PlacementIntentStateOpen {
					t.Fatalf("create pending placement: intent=%+v error=%v", intent, createErr)
				}
			case "unacknowledged reuse":
				launchID, createErr := CreateLaunch(database, &Launch{Status: LaunchStatusRunning})
				if createErr != nil {
					t.Fatal(createErr)
				}
				err = RecordPendingReuseJobsRequest(database, launchID, "pending-private-receiver", []ReuseRequestClaim{{JobID: jobID, AttemptID: attemptID}})
			case "tombstoned":
				_, err = database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, jobID)
			case "external backend":
				_, err = database.Exec(`UPDATE job_attempts SET backend = ? WHERE id = ?`, BackendSkyPilot, attemptID)
			}
			if err != nil {
				t.Fatal(err)
			}
			before, err := ListAttempts(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			var beforeIntent sql.NullString
			var beforeStop sql.NullInt64
			if err := database.QueryRow(`SELECT requested_status, cancel_requested_at FROM jobs WHERE id = ?`, jobID).Scan(&beforeIntent, &beforeStop); err != nil {
				t.Fatal(err)
			}
			if err := RecordTerminalDraftIntent(database, jobID); !errors.Is(err, ErrTerminalDraftCustody) {
				t.Fatalf("unresolved custody accepted: %v", err)
			}
			after, err := ListAttempts(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			var afterIntent sql.NullString
			var afterStop sql.NullInt64
			if err := database.QueryRow(`SELECT requested_status, cancel_requested_at FROM jobs WHERE id = ?`, jobID).Scan(&afterIntent, &afterStop); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(after, before) || afterIntent != beforeIntent || afterStop != beforeStop {
				t.Fatalf("refusal changed physical history or logical/stop intent: before=%+v after=%+v", before, after)
			}
		})
	}
}

// A move target abandoned after its source finished can be the physical latest
// attempt. Held-draft retry eligibility and the queue-toggle fence follow the
// authoritative finished source, not that abandoned target.
func TestHeldDraftFencesFollowAuthoritativeAttemptOverAbandonedMoveTarget(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", t.TempDir(), "true", "finished during move")
	if err != nil {
		t.Fatal(err)
	}
	sourceID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts
		SET status = ?, queued_at = 90, start_time = 100, end_time = 200, exit_code = 124
		WHERE id = ?`, StatusFailed, sourceID); err != nil {
		t.Fatal(err)
	}
	targetID, err := CreateAttempt(database, jobID, "host-beta", nil, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if err := AbandonAttempt(database, targetID, "move obsoleted: source finished", nil); err != nil {
		t.Fatal(err)
	}
	if err := RecordTerminalDraftIntent(database, jobID); err != nil {
		t.Fatalf("hold the finished source as a draft: %v", err)
	}

	held, err := HeldDraftRequiresFreshAttempt(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if !held {
		t.Fatal("held finished source was not recognized behind a newer abandoned target")
	}
	if err := SetAttemptPendingStatus(database, jobID, StatusQueued); err == nil {
		t.Fatal("queue toggle was accepted while the authoritative attempt holds an outcome")
	}
	var pending sql.NullString
	if err := database.QueryRow(`SELECT pending_status FROM job_attempts WHERE id = ?`, targetID).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending.Valid {
		t.Fatalf("abandoned target was stamped pending %q", pending.String)
	}
	if err := ClearPendingAndUpdateStatus(database, jobID, StatusQueued); !errors.Is(err, ErrAttemptAlreadyTerminal) {
		t.Fatalf("reset to queued through the abandoned target: err = %v, want ErrAttemptAlreadyTerminal", err)
	}
}
