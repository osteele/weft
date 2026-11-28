package main

import (
	"bytes"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/jobspend"
	"github.com/osteele/weft/internal/runner"
)

func TestUnsafeManifestWithholdsOutcomesWithoutInventingExitCodes(t *testing.T) {
	manager := &bgWorkManager{}
	manager.FencePhysicalAttempt(741, t.TempDir())
	manager.WithholdJobCompletion(742)
	healthy := runner.JobCompletionSummary{JobID: 743, ExitCode: 0, UploadStatus: "ok", OutputBytes: 97}
	manifest := &runner.InstanceCompletionManifest{Jobs: []runner.JobCompletionSummary{
		{JobID: 741, ExitCode: 0, UploadStatus: "ok"}, healthy, {JobID: 742, ExitCode: 0, UploadStatus: "ok"},
	}}
	manager.WithholdUnsafeManifest(manifest)
	if !reflect.DeepEqual(manifest.Jobs, []runner.JobCompletionSummary{healthy}) {
		t.Fatalf("unproven or altered outcome published: %+v", manifest.Jobs)
	}
	if manifest.ExitCode != 1 {
		t.Fatalf("instance did not expose incomplete evidence: %+v", manifest)
	}
}

func TestPhysicalFenceWithUnknownRootRetainsEveryCandidateWorkdir(t *testing.T) {
	manager := &bgWorkManager{}
	manager.FencePhysicalAttempt(744, "")
	if !manager.PhysicalWorkdirUnsafe(t.TempDir()) {
		t.Fatal("unknown root was mistaken for a safe unrelated directory")
	}
}

func TestFinalSpendReceiptRequiresExactJournalIdentity(t *testing.T) {
	previous := jobSpendStateDir
	jobSpendStateDir = t.TempDir()
	t.Cleanup(func() { jobSpendStateDir = previous })
	for _, mismatch := range []string{"job", "attempt", "matching"} {
		t.Run(mismatch, func(t *testing.T) {
			grant := jobspend.Grant{Scope: jobspend.Scope, JobID: 745, AttemptID: 746, HourlyRateMicros: 3_600_000}
			job := cloud.AgentJob{ID: grant.JobID, RunID: grant.AttemptID, SpendGrant: &grant}
			storedGrant := grant
			if mismatch == "job" {
				storedGrant.JobID++
			}
			if mismatch == "attempt" {
				storedGrant.AttemptID++
			}
			receipt := jobspend.Receipt{Grant: storedGrant, Outcome: jobspend.ReceiptNeverStarted}
			name := spendStatePath(job.ID, job.RunID)
			if err := storeSpendState(name, receipt); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			finalizeErr := finalizeSpendState(job.ID, job.RunID, time.Unix(1800000000, 0))
			consumeErr := requireFinalSpendReceipt(job)
			if mismatch == "matching" {
				if finalizeErr != nil || consumeErr != nil {
					t.Fatalf("matching positive finality refused: %v %v", finalizeErr, consumeErr)
				}
			} else if finalizeErr == nil || consumeErr == nil {
				t.Fatalf("foreign journal accepted: finalize=%v consume=%v", finalizeErr, consumeErr)
			}
			after, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("identity checking rewrote a retained final journal")
			}
		})
	}
}
