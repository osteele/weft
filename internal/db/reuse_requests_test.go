package db

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataplane"
)

func TestRollbackRejectedReuseClaimOnlyTouchesNeverStartedAttemptOnLaunch(t *testing.T) {
	database := SetupTestDB(t)
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090"})
	if err != nil {
		t.Fatal(err)
	}
	otherLaunch, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090"})
	if err != nil {
		t.Fatal(err)
	}
	newClaim := func() ReuseRequestClaim {
		t.Helper()
		jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "queued", "")
		if err != nil {
			t.Fatal(err)
		}
		if err := SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatal(err)
		}
		attemptID, err := GetLatestAttemptID(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		return ReuseRequestClaim{JobID: jobID, AttemptID: attemptID}
	}

	// Started: execution evidence wins over any rejection.
	started := newClaim()
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE id = ?`, time.Now().Unix(), started.AttemptID); err != nil {
		t.Fatal(err)
	}
	if out, err := RollbackRejectedReuseClaim(database, launchID, started, "nack"); err != nil || out != ReuseRollbackStarted {
		t.Fatalf("started claim outcome = %q (%v), want %q", out, err, ReuseRollbackStarted)
	}

	// Wrong launch: the evidence is about a different destination.
	mismatched := newClaim()
	if out, err := RollbackRejectedReuseClaim(database, otherLaunch, mismatched, "nack"); err != nil || out != ReuseRollbackMismatch {
		t.Fatalf("mismatched claim outcome = %q (%v), want %q", out, err, ReuseRollbackMismatch)
	}

	// User retraction: the cancel flow owns the attempt; no requeue.
	canceled := newClaim()
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusCanceled, canceled.JobID); err != nil {
		t.Fatal(err)
	}
	if out, err := RollbackRejectedReuseClaim(database, launchID, canceled, "nack"); err != nil || out != ReuseRollbackUserIntent {
		t.Fatalf("canceled claim outcome = %q (%v), want %q", out, err, ReuseRollbackUserIntent)
	}

	for _, claim := range []ReuseRequestClaim{started, mismatched, canceled} {
		var reason string
		if err := database.QueryRow(`SELECT COALESCE(abandoned_reason, '') FROM job_attempts WHERE id = ?`, claim.AttemptID).Scan(&reason); err != nil {
			t.Fatal(err)
		}
		if reason != "" {
			t.Fatalf("attempt %d marked %q without a permitted rollback", claim.AttemptID, reason)
		}
	}

	// Never started, current, on this launch: requeued and marked neutral;
	// replaying the same evidence only re-confirms the neutral mark.
	rejected := newClaim()
	if out, err := RollbackRejectedReuseClaim(database, launchID, rejected, "source dir busy"); err != nil || out != ReuseRollbackRequeued {
		t.Fatalf("rejected claim outcome = %q (%v), want %q", out, err, ReuseRollbackRequeued)
	}
	if out, err := RollbackRejectedReuseClaim(database, launchID, rejected, "source dir busy"); err != nil || out != ReuseRollbackNeutralized {
		t.Fatalf("replayed rejection outcome = %q (%v), want %q", out, err, ReuseRollbackNeutralized)
	}
	job, err := GetJobByID(database, rejected.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LaunchID != nil || job.EffectiveStatus() != StatusQueued {
		t.Fatalf("rejected job launch=%v status=%q, want unplaced queued", job.LaunchID, job.EffectiveStatus())
	}
}

func TestRejectedCheckpointMainReturnsToDraftAndCanBeReclaimed(t *testing.T) {
	database := SetupTestDB(t)
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090"})
	if err != nil {
		t.Fatal(err)
	}
	ordinaryID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "python ordinary.py", "ordinary", "")
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "python main.py", "checkpoint main", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusDraft, jobID); err != nil {
		t.Fatal(err)
	}
	required := dataplane.CheckpointRequirement{InstanceID: launchID, ID: "hold_01", ArtifactSHA256: strings.Repeat("a", 64)}
	if err := BindDraftCheckpointRequirement(context.Background(), database, jobID, required); err != nil {
		t.Fatal(err)
	}
	for round := range 2 {
		if err := SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatal(err)
		}
		attemptID, err := GetLatestAttemptID(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		claim := ReuseRequestClaim{JobID: jobID, AttemptID: attemptID}
		if _, err := RollbackRejectedReuseClaim(database, launchID, claim, "checkpoint admission rejected"); err != nil {
			t.Fatal(err)
		}
		main, err := GetJobByID(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		if main.EffectiveStatus() != StatusDraft || main.LaunchID != nil || main.Metadata == nil ||
			main.Metadata.CheckpointRequirement == nil || *main.Metadata.CheckpointRequirement != required {
			t.Fatalf("round %d: rejected checkpoint main lost draft isolation or binding: %+v", round, main)
		}
		unplaced, err := ListUnplacedJobs(context.Background(), database)
		if err != nil {
			t.Fatal(err)
		}
		if len(unplaced) != 1 || unplaced[0].ID != ordinaryID {
			t.Fatalf("round %d: ordinary placement contains checkpoint main or lost unrelated work: %+v", round, unplaced)
		}
		if err := BindDraftCheckpointRequirement(context.Background(), database, jobID, required); err != nil {
			t.Fatalf("round %d: explicit continuation cannot reclaim the draft: %v", round, err)
		}
		var abandoned string
		var started sql.NullInt64
		if err := database.QueryRow(`SELECT abandoned_reason, start_time FROM job_attempts WHERE id = ?`, attemptID).Scan(&abandoned, &started); err != nil {
			t.Fatal(err)
		}
		if abandoned != AttemptAbandonedReuseDestinationRejected || started.Valid {
			t.Fatalf("round %d: rejected physical attempt rewritten: abandoned=%q start=%v", round, abandoned, started)
		}
	}
}

func TestCheckpointMainReturnsToDraftWhenInstanceTerminates(t *testing.T) {
	for _, running := range []bool{false, true} {
		t.Run(fmt.Sprintf("running=%t", running), func(t *testing.T) {
			database := SetupTestDB(t)
			launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090"})
			if err != nil {
				t.Fatal(err)
			}
			jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "python main.py", "checkpoint main", "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusDraft, jobID); err != nil {
				t.Fatal(err)
			}
			required := dataplane.CheckpointRequirement{InstanceID: launchID, ID: "hold_01", ArtifactSHA256: strings.Repeat("a", 64)}
			if err := BindDraftCheckpointRequirement(context.Background(), database, jobID, required); err != nil {
				t.Fatal(err)
			}
			if err := SetJobLaunchID(database, jobID, launchID); err != nil {
				t.Fatal(err)
			}
			attemptID, err := GetLatestAttemptID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if running {
				if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = ? WHERE id = ?`, StatusRunning, time.Now().Unix(), attemptID); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := ApplyLaunchTerminalTransition(database, launchID, LaunchTerminalTransition{
				Status: LaunchStatusFailed, ResetJobs: true, AttemptOutcome: AttemptOutcomeOrphaned,
			}); err != nil {
				t.Fatal(err)
			}
			main, err := GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if main.EffectiveStatus() != StatusDraft || main.Metadata == nil ||
				main.Metadata.CheckpointRequirement == nil || *main.Metadata.CheckpointRequirement != required {
				t.Fatalf("instance termination lost main draft isolation or binding: %+v", main)
			}
			unplaced, err := ListUnplacedJobs(context.Background(), database)
			if err != nil {
				t.Fatal(err)
			}
			if len(unplaced) != 0 {
				t.Fatalf("checkpoint main leaked into ordinary placement after termination: %+v", unplaced)
			}
		})
	}
}

func TestPendingReuseJobsRequestBindingRoundTrip(t *testing.T) {
	database := SetupTestDB(t)
	claims := []ReuseRequestClaim{{JobID: 11, AttemptID: 101}, {JobID: 12, AttemptID: 102}}
	if err := RecordPendingReuseJobsRequest(database, 7, "req-a", claims); err != nil {
		t.Fatal(err)
	}
	if err := RecordPendingReuseJobsRequest(database, 8, "req-b", claims[:1]); err != nil {
		t.Fatal(err)
	}
	pending, err := ListPendingReuseJobsRequests(database)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 2 || pending[0].LaunchID != 7 || pending[0].RequestID != "req-a" || len(pending[0].Claims) != 2 ||
		pending[1].LaunchID != 8 || len(pending[1].Claims) != 1 {
		t.Fatalf("pending = %+v", pending)
	}
	// Host-scoped deferred-operation processing never sees the binding.
	if ops, err := GetDeferredOperations(database, ""); err != nil || len(ops) != 3 {
		t.Fatalf("binding rows = %d (%v), want 3 hostless rows", len(ops), err)
	}
	hosts, err := ListUniqueActiveHosts(context.Background(), database)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hosts {
		if h == "" {
			t.Fatal("hostless binding leaked into active host processing")
		}
	}
	if err := ResolvePendingReuseJobsRequest(database, 7, "req-a"); err != nil {
		t.Fatal(err)
	}
	pending, err = ListPendingReuseJobsRequests(database)
	if err != nil || len(pending) != 1 || pending[0].RequestID != "req-b" {
		t.Fatalf("after resolve pending = %+v (%v), want only req-b", pending, err)
	}
}
