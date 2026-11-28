package db

import (
	"context"
	"testing"

	"github.com/osteele/weft/internal/dataplane"
)

// A committed receipt keeps the exact superseded path discoverable as pending
// until the removal is acknowledged, and the acknowledgment clears exactly
// that reference without disturbing the receipt.
func TestBindKeepsSupersededPathPendingUntilReleaseAcknowledged(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID := receiptAttempt(t, database)
	legacy := "system/timeseries/sha256/" + receiptDigestA
	insertLegacyRawObject(t, database, jobID, runID, TimeseriesRawKind, legacy, receiptDigestA)

	released, err := BindRawTelemetryReceipt(context.Background(), database, validReceipt(t, jobID, runID, TimeseriesRawKind, receiptDigestA))
	if err != nil || released != legacy {
		t.Fatalf("bind over legacy copy = %q, %v", released, err)
	}
	obj, err := GetRawTelemetryObject(database, runID, TimeseriesRawKind)
	if err != nil || obj == nil || !obj.Durable() ||
		obj.R2Key != dataplane.JobAttemptRawTimeseries(jobID, runID) ||
		obj.SHA256 != receiptDigestA || obj.StoredPath != legacy {
		t.Fatalf("committed receipt forgot the pending release path: %+v, %v", obj, err)
	}
	local, err := ListLocalRawTelemetryObjects(database, runID, 0)
	if err != nil || len(local) != 1 || local[0].StoredPath != legacy || local[0].SHA256 != receiptDigestA ||
		local[0].JobID != jobID || local[0].AttemptID != runID || local[0].Kind != TimeseriesRawKind {
		t.Fatalf("pending release not discoverable after a failed removal: %+v, %v", local, err)
	}
	summary, err := SummarizeLocalRawTelemetryObjects(database, runID)
	if err != nil || summary.SupersededObjects != 1 || summary.PendingObjects != 0 {
		t.Fatalf("local summary with a pending release = %+v, %v", summary, err)
	}

	if err := AcknowledgeRawTelemetryLocalRelease(context.Background(), database, released); err != nil {
		t.Fatalf("acknowledge removal: %v", err)
	}
	obj, err = GetRawTelemetryObject(database, runID, TimeseriesRawKind)
	if err != nil || obj == nil || !obj.Durable() || obj.StoredPath != "" || obj.SHA256 != receiptDigestA ||
		obj.R2Key != dataplane.JobAttemptRawTimeseries(jobID, runID) {
		t.Fatalf("acknowledgment disturbed the receipt: %+v, %v", obj, err)
	}
	if local, err = ListLocalRawTelemetryObjects(database, runID, 0); err != nil || len(local) != 0 {
		t.Fatalf("local objects after acknowledgment = %+v, %v", local, err)
	}

	// A rerun rebinds the same receipt: nothing is pending, nothing changes.
	if released, err = BindRawTelemetryReceipt(context.Background(), database, validReceipt(t, jobID, runID, TimeseriesRawKind, receiptDigestA)); err != nil || released != "" {
		t.Fatalf("rebind after acknowledgment = %q, %v", released, err)
	}
}

// A shared legacy blob is releasable only by the binding whose row is the last
// one still depending on the local bytes. Earlier holders keep the exact path
// as pending-release metadata, and the one acknowledgment clears every holder.
func TestSharedLegacyBlobHoldsUntilLastBindingAcknowledges(t *testing.T) {
	database := SetupTestDB(t)
	firstJob, firstRun := receiptAttempt(t, database)
	secondJob, secondRun := receiptAttempt(t, database)
	shared := "system/telemetry/sha256/" + receiptDigestA
	insertLegacyRawObject(t, database, firstJob, firstRun, TelemetryRawKind, shared, receiptDigestA)
	insertLegacyRawObject(t, database, secondJob, secondRun, TelemetryRawKind, shared, receiptDigestA)

	released, err := BindRawTelemetryReceipt(context.Background(), database, validReceipt(t, firstJob, firstRun, TelemetryRawKind, receiptDigestA))
	if err != nil || released != "" {
		t.Fatalf("first bind released %q, %v; the other row still needs the blob", released, err)
	}
	first, err := GetRawTelemetryObject(database, firstRun, TelemetryRawKind)
	if err != nil || first == nil || !first.Durable() || first.StoredPath != shared {
		t.Fatalf("first holder lost its pending release reference: %+v, %v", first, err)
	}
	second, err := GetRawTelemetryObject(database, secondRun, TelemetryRawKind)
	if err != nil || second == nil || second.Durable() || second.StoredPath != shared {
		t.Fatalf("unpublished sharer was disturbed: %+v, %v", second, err)
	}

	released, err = BindRawTelemetryReceipt(context.Background(), database, validReceipt(t, secondJob, secondRun, TelemetryRawKind, receiptDigestA))
	if err != nil || released != shared {
		t.Fatalf("last bind released %q, %v", released, err)
	}
	if err := AcknowledgeRawTelemetryLocalRelease(context.Background(), database, released); err != nil {
		t.Fatalf("acknowledge removal: %v", err)
	}
	for _, runID := range []int64{firstRun, secondRun} {
		obj, err := GetRawTelemetryObject(database, runID, TelemetryRawKind)
		if err != nil || obj == nil || !obj.Durable() || obj.StoredPath != "" {
			t.Fatalf("shared reference survived the removal on attempt %d: %+v, %v", runID, obj, err)
		}
	}
	if local, err := ListLocalRawTelemetryObjects(database, 0, 0); err != nil || len(local) != 0 {
		t.Fatalf("local objects after the shared release = %+v, %v", local, err)
	}
}

// The acknowledgment is a compare-and-set on the exact named path: a binding
// whose pending reference a concurrent writer replaced with another local
// copy, and any row that still depends on local bytes, are neither cleared nor
// forgotten.
func TestAcknowledgeClearsOnlyTheExactReleasedPath(t *testing.T) {
	database := SetupTestDB(t)
	boundJob, boundRun := receiptAttempt(t, database)
	otherJob, otherRun := receiptAttempt(t, database)
	pending := "system/timeseries/sha256/" + receiptDigestA
	replacement := "system/timeseries/sha256/" + receiptDigestB
	insertLegacyRawObject(t, database, boundJob, boundRun, TimeseriesRawKind, pending, receiptDigestA)
	insertLegacyRawObject(t, database, otherJob, otherRun, TimeseriesRawKind, replacement, receiptDigestB)

	released, err := BindRawTelemetryReceipt(context.Background(), database, validReceipt(t, boundJob, boundRun, TimeseriesRawKind, receiptDigestA))
	if err != nil || released != pending {
		t.Fatalf("bind = %q, %v", released, err)
	}
	// A concurrent writer re-binds the row to a different local copy before
	// the first release is acknowledged.
	if _, err := database.Exec(`UPDATE job_timeseries_raw_objects SET stored_path = ? WHERE attempt_id = ?`,
		replacement, boundRun); err != nil {
		t.Fatal(err)
	}
	// The superseded path no longer names any row; acknowledging it is an
	// idempotent no-op that must not clear the replacement.
	if err := AcknowledgeRawTelemetryLocalRelease(context.Background(), database, pending); err != nil {
		t.Fatalf("acknowledge superseded path: %v", err)
	}
	obj, err := GetRawTelemetryObject(database, boundRun, TimeseriesRawKind)
	if err != nil || obj == nil || obj.StoredPath != replacement {
		t.Fatalf("acknowledgment cleared a replacement binding: %+v, %v", obj, err)
	}
	unpublished, err := GetRawTelemetryObject(database, otherRun, TimeseriesRawKind)
	if err != nil || unpublished == nil || unpublished.Durable() || unpublished.StoredPath != replacement {
		t.Fatalf("acknowledgment disturbed an unpublished source: %+v, %v", unpublished, err)
	}

	// Acknowledging the replacement path clears only the durable row naming
	// it; the unpublished source keeps its local reference and its work.
	if err := AcknowledgeRawTelemetryLocalRelease(context.Background(), database, replacement); err != nil {
		t.Fatalf("acknowledge replacement: %v", err)
	}
	if obj, err = GetRawTelemetryObject(database, boundRun, TimeseriesRawKind); err != nil || obj == nil || obj.StoredPath != "" {
		t.Fatalf("replacement acknowledgment = %+v, %v", obj, err)
	}
	if unpublished, err = GetRawTelemetryObject(database, otherRun, TimeseriesRawKind); err != nil ||
		unpublished == nil || unpublished.StoredPath != replacement {
		t.Fatalf("another path's acknowledgment cleared an unpublished source: %+v, %v", unpublished, err)
	}
}

// A complete stream may supersede a durable snapshot while the snapshot's
// legacy release is still pending. The registry's authority becomes the new
// receipt; the superseded local path remains exactly that - pending-release
// metadata, never the newer receipt's bytes - and is released afterwards.
func TestSupersedingReceiptKeepsPendingReleaseMetadataOfSupersededCopy(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID := receiptAttempt(t, database)
	legacy := "system/timeseries/sha256/" + receiptDigestA
	insertLegacyRawObject(t, database, jobID, runID, TimeseriesRawKind, legacy, receiptDigestA)

	snapshot := validReceipt(t, jobID, runID, TimeseriesRawKind, receiptDigestA)
	snapshotKey, err := RawTelemetrySnapshotKey(snapshot.Kind, jobID, runID, snapshot.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.R2Key = snapshotKey
	released, err := BindRawTelemetryReceipt(context.Background(), database, snapshot)
	if err != nil || released != legacy {
		t.Fatalf("snapshot bind over legacy copy = %q, %v", released, err)
	}

	complete := validReceipt(t, jobID, runID, TimeseriesRawKind, receiptDigestB)
	released, err = BindRawTelemetryReceipt(context.Background(), database, complete)
	if err != nil || released != legacy {
		t.Fatalf("complete bind with a pending release = %q, %v", released, err)
	}
	obj, err := GetRawTelemetryObject(database, runID, TimeseriesRawKind)
	if err != nil || obj == nil || !obj.Complete() ||
		obj.R2Key != dataplane.JobAttemptRawTimeseries(jobID, runID) ||
		obj.SHA256 != receiptDigestB || obj.StoredPath != legacy {
		t.Fatalf("superseding receipt = %+v, %v", obj, err)
	}
	if err := AcknowledgeRawTelemetryLocalRelease(context.Background(), database, legacy); err != nil {
		t.Fatalf("acknowledge superseded copy: %v", err)
	}
	if obj, err = GetRawTelemetryObject(database, runID, TimeseriesRawKind); err != nil || obj == nil ||
		obj.StoredPath != "" || !obj.Complete() {
		t.Fatalf("acknowledgment after supersede = %+v, %v", obj, err)
	}
}
