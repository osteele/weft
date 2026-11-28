package telemetryarchive

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
)

// legacyBlobPath resolves a stored blob path inside the isolated data root.
func legacyBlobPath(dataRoot, stored string) string {
	return filepath.Join(dataRoot, "weft", "artifacts", stored)
}

// forceLocalReleaseFailure replaces the blob file with a directory, so
// RemoveSystemBlob refuses the removal through its real guard (it never
// removes directories). No production hook or mock is involved.
func forceLocalReleaseFailure(t *testing.T, blob string) {
	t.Helper()
	if err := os.Remove(blob); err != nil {
		t.Fatalf("prepare release failure at %s: %v", blob, err)
	}
	if err := os.Mkdir(blob, 0o700); err != nil {
		t.Fatalf("prepare release failure at %s: %v", blob, err)
	}
}

// Failed physical release preserves the pending path, R2 receipt and covered-row
// pruning; a later archive pass can finish releasing the superseded copy.
func TestFailedLocalReleaseKeepsExactPathUntilRerunReleasesIt(t *testing.T) {
	dataRoot, _ := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := timeseriesFixture(t, database)
	stored := insertLegacyLocalObject(t, database, jobID, runID, db.TimeseriesRawKind, raw)
	blob := legacyBlobPath(dataRoot, stored)
	forceLocalReleaseFailure(t, blob)

	store := NewMemoryStore()
	err := PublishTimeseries(context.Background(), database, store, jobID, runID, timeseriesStream(t, raw), "")
	if !errors.Is(err, ErrLocalReleaseFailed) || !strings.Contains(err.Error(), stored) {
		t.Fatalf("finalize with a failing local release = %v", err)
	}
	if _, err := os.Stat(blob); err != nil {
		t.Fatalf("superseded blob vanished with the failed release: %v", err)
	}

	// R2 custody, the retained summary and covered pruning all committed.
	key := r2keys.JobAttemptRawTimeseries(jobID, runID)
	if remote, ok := store.Object(key); !ok || !bytes.Equal(remote, raw) {
		t.Fatalf("R2 custody after the failed release = %q, %v", remote, ok)
	}
	obj, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil || obj == nil || !obj.Durable() || !obj.Complete() || obj.R2Key != key ||
		obj.SizeBytes != int64(len(raw)) || obj.SHA256 != digestOf(raw) || obj.StoredPath != stored {
		t.Fatalf("receipt after the failed release = %+v, %v", obj, err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("covered rows after the failed release = %v, %v", rows, err)
	}
	if summary, err := db.GetTimeseriesSummaryByRun(database, runID); err != nil || summary == nil || summary.SampleCount != 2 {
		t.Fatalf("summary after the failed release = %+v, %v", summary, err)
	}

	// The exact legacy path is rediscoverable as pending with its full
	// attempt/kind/path/digest ownership.
	pending, err := db.ListLocalRawTelemetryObjects(database, runID, 0)
	if err != nil || len(pending) != 1 || pending[0].StoredPath != stored || pending[0].JobID != jobID ||
		pending[0].AttemptID != runID || pending[0].Kind != db.TimeseriesRawKind ||
		pending[0].SHA256 != digestOf(raw) || pending[0].SizeBytes != int64(len(raw)) || !pending[0].Durable() {
		t.Fatalf("pending release after the failure = %+v, %v", pending, err)
	}
	stale := pending[0]

	// Remove the failure condition by restoring the exact blob bytes, then
	// rerun the archival API: it must delete that exact file and clear the
	// pending reference without re-uploading or touching R2 custody.
	if err := os.Remove(blob); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blob, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	puts := store.Puts
	result, err := BankLocalObject(context.Background(), database, store, stale)
	if err != nil || result.Released != stored || result.Receipt.Key != key {
		t.Fatalf("resumed release = %+v, %v", result, err)
	}
	if store.Puts != puts {
		t.Fatalf("resumed release re-uploaded %d object(s)", store.Puts-puts)
	}
	if _, err := os.Stat(blob); !os.IsNotExist(err) {
		t.Fatalf("exact blob after the resumed release: %v", err)
	}
	if obj, err = db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil || obj == nil ||
		!obj.Durable() || obj.StoredPath != "" || obj.SHA256 != digestOf(raw) || obj.R2Key != key {
		t.Fatalf("receipt after the resumed release = %+v, %v", obj, err)
	}
	if pending, err = db.ListLocalRawTelemetryObjects(database, 0, 0); err != nil || len(pending) != 0 {
		t.Fatalf("pending releases after the resumed release = %+v, %v", pending, err)
	}
	if remote, ok := store.Object(key); !ok || !bytes.Equal(remote, raw) {
		t.Fatalf("R2 custody changed during the release = %q, %v", remote, ok)
	}

	// The rerun is idempotent: a stale caller and a repeat finalization both
	// succeed without further effect.
	if result, err = BankLocalObject(context.Background(), database, store, stale); err != nil || result.Released != "" {
		t.Fatalf("idempotent rerun with a stale object = %+v, %v", result, err)
	}
	if err := FinalizeTimeseries(context.Background(), database, jobID, runID, timeseriesStream(t, raw), "", recordedReceipt(obj)); err != nil {
		t.Fatalf("repeat finalization after the release = %v", err)
	}
}

// The exact named body being positively absent is also a completed release:
// the rerun acknowledges it and clears the pending reference without error.
func TestFailedLocalReleaseResumesWhenBlobIsPositivelyAbsent(t *testing.T) {
	dataRoot, _ := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := timeseriesFixture(t, database)
	stored := insertLegacyLocalObject(t, database, jobID, runID, db.TimeseriesRawKind, raw)
	blob := legacyBlobPath(dataRoot, stored)
	forceLocalReleaseFailure(t, blob)

	store := NewMemoryStore()
	if err := PublishTimeseries(context.Background(), database, store, jobID, runID, timeseriesStream(t, raw), ""); !errors.Is(err, ErrLocalReleaseFailed) {
		t.Fatalf("finalize with a failing local release = %v", err)
	}
	pending, err := db.ListLocalRawTelemetryObjects(database, runID, 0)
	if err != nil || len(pending) != 1 || pending[0].StoredPath != stored {
		t.Fatalf("pending release after the failure = %+v, %v", pending, err)
	}
	// The failure condition is removed by the body's absence, not a new file.
	if err := os.Remove(blob); err != nil {
		t.Fatal(err)
	}
	result, err := BankLocalObject(context.Background(), database, store, pending[0])
	if err != nil || result.Released != stored {
		t.Fatalf("release over an absent blob = %+v, %v", result, err)
	}
	if _, err := os.Stat(blob); !os.IsNotExist(err) {
		t.Fatalf("absent blob reappeared: %v", err)
	}
	if obj, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil || obj == nil ||
		obj.StoredPath != "" || !obj.Durable() || obj.SHA256 != digestOf(raw) {
		t.Fatalf("receipt after the absent-blob release = %+v, %v", obj, err)
	}
	if pending, err = db.ListLocalRawTelemetryObjects(database, 0, 0); err != nil || len(pending) != 0 {
		t.Fatalf("pending releases after the absent-blob release = %+v, %v", pending, err)
	}
}

// A shared legacy blob is not removed while another attempt still depends on
// it, and that attempt's unpublished source is neither removed nor forgotten.
// The last banking removes the exact file, and its single acknowledgment
// clears every holder's pending reference.
func TestBankSharedLegacyBlobHoldsUntilLastHolderBanks(t *testing.T) {
	dataRoot, _ := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	firstJob, firstRun := runningAttempt(t, database)
	secondJob, secondRun := runningAttempt(t, database)
	raw := []byte("{\"ts\":10,\"cpu_pct\":25,\"rss_kb\":100}\n")
	firstStored := insertLegacyLocalObject(t, database, firstJob, firstRun, db.TimeseriesRawKind, raw)
	secondStored := insertLegacyLocalObject(t, database, secondJob, secondRun, db.TimeseriesRawKind, raw)
	if firstStored != secondStored {
		t.Fatalf("identical bytes must share one content-addressed blob: %q != %q", firstStored, secondStored)
	}
	blob := legacyBlobPath(dataRoot, firstStored)
	first, err := db.GetRawTelemetryObject(database, firstRun, db.TimeseriesRawKind)
	if err != nil || first == nil {
		t.Fatal(err)
	}
	second, err := db.GetRawTelemetryObject(database, secondRun, db.TimeseriesRawKind)
	if err != nil || second == nil {
		t.Fatal(err)
	}

	store := NewMemoryStore()
	// The other attempt still reads these bytes: no removal responsibility.
	result, err := BankLocalObject(context.Background(), database, store, *first)
	if err != nil || result.Released != "" {
		t.Fatalf("first bank released %q, %v; the sharer still needs the blob", result.Released, err)
	}
	if _, err := os.Stat(blob); err != nil {
		t.Fatalf("shared blob removed while another attempt needs it: %v", err)
	}
	if banked, err := db.GetRawTelemetryObject(database, firstRun, db.TimeseriesRawKind); err != nil ||
		banked == nil || !banked.Durable() || banked.StoredPath != firstStored {
		t.Fatalf("first holder lost its pending release reference: %+v, %v", banked, err)
	}
	if holder, err := db.GetRawTelemetryObject(database, secondRun, db.TimeseriesRawKind); err != nil ||
		holder == nil || holder.Durable() || holder.StoredPath != secondStored {
		t.Fatalf("unpublished sharer was disturbed: %+v, %v", holder, err)
	}

	// The last holder banks: the exact shared blob is removed and both rows
	// are cleared together.
	result, err = BankLocalObject(context.Background(), database, store, *second)
	if err != nil || result.Released != secondStored {
		t.Fatalf("last bank released %q, %v", result.Released, err)
	}
	if _, err := os.Stat(blob); !os.IsNotExist(err) {
		t.Fatalf("exact shared blob after the last bank: %v", err)
	}
	for _, runID := range []int64{firstRun, secondRun} {
		if obj, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil ||
			obj == nil || !obj.Durable() || obj.StoredPath != "" {
			t.Fatalf("shared reference survived the removal on attempt %d: %+v, %v", runID, obj, err)
		}
	}
	if remote, ok := store.Object(result.Receipt.Key); !ok || !bytes.Equal(remote, raw) {
		t.Fatalf("banked shared bytes = %q, %v", remote, ok)
	}
}

func TestFailedReleaseAcknowledgmentResumesAfterPhysicalRemoval(t *testing.T) {
	dataRoot, _ := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := timeseriesFixture(t, database)
	stored := insertLegacyLocalObject(t, database, jobID, runID, db.TimeseriesRawKind, raw)
	blob := legacyBlobPath(dataRoot, stored)
	store := NewMemoryStore()
	receipt, err := PublishSnapshot(t.Context(), store, jobID, runID, db.TimeseriesRawKind,
		bytes.NewReader(raw), Expectation{Size: int64(len(raw)), SHA256: digestOf(raw)})
	if err != nil {
		t.Fatal(err)
	}
	released, err := db.BindRawTelemetryReceipt(t.Context(), database, receiptObject(receipt, 1))
	if err != nil || released != stored {
		t.Fatalf("verified pending release = %q, %v", released, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := releaseLocal(ctx, database, released); !errors.Is(err, ErrLocalReleaseFailed) || !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted release acknowledgment = %v", err)
	}
	if _, err := os.Stat(blob); !os.IsNotExist(err) {
		t.Fatalf("physical copy after interrupted acknowledgment: %v", err)
	}
	pending, err := db.ListLocalRawTelemetryObjects(database, runID, 0)
	if err != nil || len(pending) != 1 || pending[0].StoredPath != stored || !pending[0].Durable() {
		t.Fatalf("pending acknowledgment after physical removal = %+v, %v", pending, err)
	}

	puts := store.Puts
	if _, err := BankLocalObject(t.Context(), database, store, pending[0]); err != nil {
		t.Fatalf("resume over positively absent local copy: %v", err)
	}
	obj, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil || obj == nil || !obj.Durable() || obj.StoredPath != "" || obj.R2Key != receipt.Key || obj.SHA256 != digestOf(raw) {
		t.Fatalf("resumed receipt lost custody or retained the acknowledged path: %+v, %v", obj, err)
	}
	if remote, ok := store.Object(receipt.Key); !ok || !bytes.Equal(remote, raw) || store.Puts != puts {
		t.Fatalf("resuming acknowledgment changed verified R2 custody: %q, %v, puts %d -> %d", remote, ok, puts, store.Puts)
	}
}
