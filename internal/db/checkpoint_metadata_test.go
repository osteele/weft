package db

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/dataplane"
)

func TestCheckpointMetadataSurvivesSourcePinnedClaims(t *testing.T) {
	for _, producer := range []bool{false, true} {
		t.Run(fmt.Sprintf("producer=%t", producer), func(t *testing.T) {
			database := SetupTestDB(t)
			launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			id, err := RecordQueuedWithGPU(database, "", t.TempDir(), "python stage.py", "checkpoint", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := SetJobLaunchID(database, id, launchID); err != nil {
				t.Fatal(err)
			}
			if err := ResetJobToUnplaced(database, id); err != nil {
				t.Fatal(err)
			}
			meta := JobMetadata{Source: &JobSourceMetadata{Pin: &JobSourcePinMetadata{Hash: strings.Repeat("b", 64)}}}
			required := dataplane.CheckpointRequirement{InstanceID: launchID, ID: "hold_01", ArtifactSHA256: strings.Repeat("a", 64)}
			spec := dataplane.AllocationCheckpointSpec{ArtifactPath: "forecast.json", HoldSeconds: 60}
			if producer {
				meta.AllocationCheckpoint = &spec
			}
			body, err := json.Marshal(meta)
			if err != nil {
				t.Fatal(err)
			}
			// Seed an authoritative attempt before binding the draft, as source-pinned submissions do.
			if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = ? WHERE job_id = ?`, string(body), id); err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE jobs SET job_metadata = ?, requested_status = 'draft' WHERE id = ?`, string(body), id); err != nil {
				t.Fatal(err)
			}
			if !producer {
				if err := BindDraftCheckpointRequirement(t.Context(), database, id, required); err != nil {
					t.Fatal(err)
				}
				bound, err := GetJobByID(database, id)
				if err != nil {
					t.Fatal(err)
				}
				if bound.Metadata == nil || bound.Metadata.CheckpointRequirement == nil || *bound.Metadata.CheckpointRequirement != required {
					t.Fatalf("draft binding hidden by attempt metadata: %+v", bound.Metadata)
				}
			}
			for round := range 2 {
				if err := SetJobLaunchID(database, id, launchID); err != nil {
					t.Fatal(err)
				}
				got, err := GetJobByID(database, id)
				if err != nil {
					t.Fatal(err)
				}
				if got.Metadata == nil || got.Metadata.Source == nil || got.Metadata.Source.Pin == nil || got.Metadata.Source.Pin.Hash != meta.Source.Pin.Hash {
					t.Fatal("claim lost source pin")
				}
				if producer {
					if got.Metadata.AllocationCheckpoint == nil || *got.Metadata.AllocationCheckpoint != spec {
						t.Fatalf("round %d: claim lost producer checkpoint: %+v", round, got.Metadata)
					}
				} else if got.Metadata.CheckpointRequirement == nil || *got.Metadata.CheckpointRequirement != required {
					t.Fatalf("round %d: claim lost main binding: %+v", round, got.Metadata)
				}
				attemptID, err := GetLatestAttemptID(database, id)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := RollbackRejectedReuseClaim(database, launchID, ReuseRequestClaim{JobID: id, AttemptID: attemptID}, "refused"); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestDestroyingPhaseRestoresCheckpointDraft(t *testing.T) {
	for _, update := range []bool{false, true} {
		t.Run(fmt.Sprintf("update=%t", update), func(t *testing.T) {
			database := SetupTestDB(t)
			launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			if update {
				if _, err := UpsertLaunchLiveState(database, LaunchLiveState{LaunchID: launchID, InstancePhase: "running"}); err != nil {
					t.Fatal(err)
				}
			}
			id, err := RecordQueuedWithGPU(database, "", t.TempDir(), "python main.py", "checkpoint", "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE jobs SET requested_status = 'draft' WHERE id = ?`, id); err != nil {
				t.Fatal(err)
			}
			required := dataplane.CheckpointRequirement{InstanceID: launchID, ID: "hold_01", ArtifactSHA256: strings.Repeat("a", 64)}
			if err := BindDraftCheckpointRequirement(t.Context(), database, id, required); err != nil {
				t.Fatal(err)
			}
			if err := SetJobLaunchID(database, id, launchID); err != nil {
				t.Fatal(err)
			}
			if _, err := UpsertLaunchLiveState(database, LaunchLiveState{LaunchID: launchID, InstancePhase: "destroying:teardown"}); err != nil {
				t.Fatal(err)
			}
			got, err := GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if got.EffectiveStatus() != StatusDraft {
				t.Fatalf("destroying phase returned main to %s", got.EffectiveStatus())
			}
			jobs, err := ListUnplacedJobs(context.Background(), database)
			if err != nil {
				t.Fatal(err)
			}
			if len(jobs) != 0 {
				t.Fatalf("bound main entered ordinary placement: %+v", jobs)
			}
			if err := BindDraftCheckpointRequirement(t.Context(), database, id, required); err != nil {
				t.Fatalf("cannot readmit main: %v", err)
			}
		})
	}
}
