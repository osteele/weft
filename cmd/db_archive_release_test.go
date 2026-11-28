package cmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/telemetryarchive"
)

// The archived release boundary must keep its resumability promise: after a
// real filesystem release failure following verified R2 publication and the
// committed finalization, the exact legacy path stays listed as pending, the
// banking pass reports it truthfully, and a later pass deletes that exact
// blob and clears the pending reference.
func TestArchiveTelemetryResumeReleasesPendingLocalCopy(t *testing.T) {
	dataRoot, _ := isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "work", "release resume")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	runID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte("{\"ts\":10,\"cpu_pct\":25,\"rss_kb\":100}\n{\"ts\":11,\"cpu_pct\":30,\"rss_kb\":120}\n")
	if err := db.InsertTimeseriesForRun(database, jobID, runID, []db.TimeseriesSample{
		{Ts: 10, CPUPct: 25, RSSKB: 100}, {Ts: 11, CPUPct: 30, RSSKB: 120},
	}); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	stored, size, capturedDigest, err := artifacts.CaptureSystemBlob(db.TimeseriesRawKind, raw)
	if err != nil || capturedDigest != hex.EncodeToString(digest[:]) {
		t.Fatalf("capture legacy blob: %v (%s)", err, capturedDigest)
	}
	now := time.Now().Unix()
	if _, err := database.Exec(`INSERT INTO job_timeseries_raw_objects
		(job_id, attempt_id, kind, r2_key, stored_path, size_bytes, sha256, etag, schema_version, confirmed_at, created_at)
		VALUES (?, ?, ?, '', ?, ?, ?, NULL, 1, ?, ?)`, jobID, runID, db.TimeseriesRawKind, stored, size, capturedDigest, now, now); err != nil {
		t.Fatal(err)
	}
	exitCode := 0
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exitCode, 7); err != nil {
		t.Fatal(err)
	}
	blob := filepath.Join(dataRoot, "weft", "artifacts", stored)
	if err := os.Remove(blob); err != nil {
		t.Fatal(err)
	}
	// RemoveSystemBlob refuses directories, so the post-commit release fails
	// through its real guard after R2 verification and the DB commit.
	if err := os.Mkdir(blob, 0o700); err != nil {
		t.Fatal(err)
	}

	store := telemetryarchive.NewMemoryStore()
	stream, err := telemetryarchive.DecodeTimeseries(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.PublishTimeseries(context.Background(), database, store, jobID, runID, stream, ""); !errors.Is(err, telemetryarchive.ErrLocalReleaseFailed) {
		t.Fatalf("publish and finalize with a failing local release = %v", err)
	}

	candidates, err := db.ListTelemetryArchiveCandidatesForAttempt(database, runID, 0)
	if err != nil || len(candidates) != 0 {
		t.Fatalf("candidates after the committed finalization = %+v, %v", candidates, err)
	}
	local, err := db.ListLocalRawTelemetryObjects(database, runID, 0)
	if err != nil || len(local) != 1 || local[0].StoredPath != stored || !local[0].Durable() {
		t.Fatalf("pending local copies after the failed release = %+v, %v", local, err)
	}

	// The pass reports the unreleased copy truthfully and stays resumable.
	var out bytes.Buffer
	if err := applyTelemetryBanking(context.Background(), &out, database, store, candidates, local); err == nil {
		t.Fatalf("banking with a pending release = %v, output %q", err, out.String())
	}
	if _, err := os.Stat(blob); err != nil {
		t.Fatalf("superseded blob vanished with the failed release: %v", err)
	}

	// Remove the failure condition by restoring the exact blob bytes; the
	// rerun deletes that exact file and clears the pending reference.
	if err := os.Remove(blob); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blob, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	local, err = db.ListLocalRawTelemetryObjects(database, runID, 0)
	if err != nil || len(local) != 1 {
		t.Fatalf("pending local copies for the rerun = %+v, %v", local, err)
	}
	puts := store.Puts
	out.Reset()
	if err := applyTelemetryBanking(context.Background(), &out, database, store, nil, local); err != nil {
		t.Fatalf("resuming banking = %v, output %q", err, out.String())
	}
	if store.Puts != puts {
		t.Fatalf("resume re-uploaded %d object(s)", store.Puts-puts)
	}
	if _, err := os.Stat(blob); !os.IsNotExist(err) {
		t.Fatalf("exact blob after the resumed release: %v", err)
	}
	banked, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil || banked == nil || !banked.Durable() || banked.StoredPath != "" || banked.SHA256 != capturedDigest {
		t.Fatalf("receipt after the resumed release = %+v, %v", banked, err)
	}
	if local, err = db.ListLocalRawTelemetryObjects(database, 0, 0); err != nil || len(local) != 0 {
		t.Fatalf("pending local copies after the resumed release = %+v, %v", local, err)
	}
	if remote, ok := store.Object(banked.R2Key); !ok || !bytes.Equal(remote, raw) {
		t.Fatalf("R2 custody changed during the release = %q, %v", remote, ok)
	}

	// A further pass finds nothing to do and changes nothing.
	local, err = db.ListLocalRawTelemetryObjects(database, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := applyTelemetryBanking(context.Background(), &out, database, store, nil, local); err != nil || store.Puts != puts {
		t.Fatalf("idempotent rerun = %v, puts %d -> %d", err, puts, store.Puts)
	}
}
