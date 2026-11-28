package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/db/migrations"
	"github.com/spf13/cobra"
)

func pruneTelemetryFixture(t *testing.T, database *sql.DB, raw []byte, durable bool) db.RawTelemetryObject {
	t.Helper()
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "work", "prune custody")
	if err != nil {
		t.Fatal(err)
	}
	runID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	stored, size, digest, err := artifacts.CaptureSystemBlob("timeseries", raw)
	if err != nil {
		t.Fatal(err)
	}
	_, err = database.Exec(`INSERT INTO job_timeseries_raw_objects
		(job_id, attempt_id, kind, r2_key, stored_path, size_bytes, sha256, confirmed_at, created_at)
		VALUES (?, ?, ?, '', ?, ?, ?, 0, 1)`, jobID, runID, db.TimeseriesRawKind, stored, size, digest)
	if err != nil {
		t.Fatal(err)
	}
	obj := db.RawTelemetryObject{JobID: jobID, AttemptID: runID, Kind: db.TimeseriesRawKind,
		StoredPath: stored, SizeBytes: size, SHA256: digest}
	if durable {
		obj.R2Key, err = db.RawTelemetryKey(obj.Kind, jobID, runID)
		if err != nil {
			t.Fatal(err)
		}
		obj.ETag = "verified-test-object"
		if _, err := db.BindRawTelemetryReceipt(context.Background(), database, obj); err != nil {
			t.Fatal(err)
		}
	}
	return obj
}

func TestPrunePublishedTelemetryPreservesUnpublishedCustody(t *testing.T) {
	isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	published := pruneTelemetryFixture(t, database, []byte("published observations\n"), true)
	pendingRaw := []byte("unpublished observations\n")
	pending := pruneTelemetryFixture(t, database, pendingRaw, false)
	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.SetOut(&bytes.Buffer{})

	if err := prunePublishedTelemetryCopies(cmd, false); err != nil {
		t.Fatal(err)
	}
	if _, err := artifacts.ReadSystemBlob(published.StoredPath, published.SizeBytes, published.SHA256); err != nil {
		t.Fatalf("preview changed the published local copy: %v", err)
	}
	if err := prunePublishedTelemetryCopies(cmd, true); err != nil {
		t.Fatal(err)
	}
	publishedPath, err := artifacts.LocalPathFromStored(published.StoredPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(publishedPath); !os.IsNotExist(err) {
		t.Fatalf("receipt-backed local copy remains: %v", err)
	}
	got, err := artifacts.ReadSystemBlob(pending.StoredPath, pending.SizeBytes, pending.SHA256)
	if err != nil || !bytes.Equal(got, pendingRaw) {
		t.Fatalf("prune lost unpublished custody: %q, %v", got, err)
	}
	stored, err := db.GetRawTelemetryObject(database, published.AttemptID, published.Kind)
	if err != nil || stored == nil || !stored.Durable() || stored.StoredPath != "" || stored.R2Key != published.R2Key {
		t.Fatalf("prune changed remote custody instead of local residency: %+v, %v", stored, err)
	}
}

func TestPrunePublishedTelemetryRetainsSharedSoleCopy(t *testing.T) {
	isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	raw := []byte("shared observations\n")
	published := pruneTelemetryFixture(t, database, raw, true)
	pending := pruneTelemetryFixture(t, database, raw, false)
	if published.StoredPath != pending.StoredPath {
		t.Fatal("fixture does not share content-addressed bytes")
	}
	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.SetOut(&bytes.Buffer{})
	if err := prunePublishedTelemetryCopies(cmd, true); err != nil {
		t.Fatal(err)
	}
	got, err := artifacts.ReadSystemBlob(pending.StoredPath, pending.SizeBytes, pending.SHA256)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("prune removed another attempt's sole local source: %q, %v", got, err)
	}
}

func TestPrunePreviewPreservesPendingMigrationAndRecovery(t *testing.T) {
	isolateTelemetryClientRoots(t)
	t.Setenv("TMPDIR", t.TempDir())
	database := db.SetupTestDB(t)
	if err := migrations.DownTo(t.Context(), database, migrations.Target()-2); err != nil {
		t.Fatal(err)
	}
	retained := filepath.Join(db.SnapshotDir(), fmt.Sprintf("jobs.db.pre-migration-v%d-20260101-000000.db", migrations.Target()-2))
	if err := db.Snapshot(database, retained); err != nil {
		t.Fatal(err)
	}
	if err := migrations.UpTo(t.Context(), database, migrations.Target()-1); err != nil {
		t.Fatal(err)
	}
	if version, err := migrations.Version(t.Context(), database); err != nil || version != migrations.Target()-1 {
		t.Fatalf("fixture has no pending migration: version=%d, error=%v", version, err)
	}
	var mode string
	if err := database.QueryRow("PRAGMA journal_mode=DELETE").Scan(&mode); err != nil || mode != "delete" {
		t.Fatalf("fixture journal mode=%q, error=%v", mode, err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(retained)
	if err != nil {
		t.Fatal(err)
	}
	recordPath := filepath.Join(filepath.Dir(db.Path()), "."+filepath.Base(db.Path())+".migration-recovery.json")
	record := fmt.Sprintf(`{"format":"weft.migration-recovery/v1","retained":{"name":%q,"size":%d}}`, filepath.Base(retained), info.Size())
	if err := os.WriteFile(recordPath, []byte(record), 0o600); err != nil {
		t.Fatal(err)
	}
	preserved := make(map[string][]byte)
	for _, path := range []string{db.Path(), recordPath, retained} {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		preserved[path] = body
	}
	cmd := newPruneCmd()
	cmd.SetArgs([]string{})
	cmd.SetContext(t.Context())
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetErr(&bytes.Buffer{})
	var mismatch *db.ErrSchemaMismatch
	if err := cmd.Execute(); !errors.As(err, &mismatch) {
		t.Errorf("preview must report the incompatible schema without migrating: %v", err)
	}
	for path, before := range preserved {
		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(after, before) {
			t.Errorf("preview changed migration custody at %s: %v", path, err)
		}
	}
	copies, err := os.ReadDir(db.SnapshotDir())
	if err != nil || len(copies) != 1 || copies[0].Name() != filepath.Base(retained) {
		t.Errorf("preview rotated recovery snapshots: %v, %v", copies, err)
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(db.Path() + suffix); !os.IsNotExist(err) {
			t.Errorf("preview created SQLite companion %s: %v", suffix, err)
		}
	}
}
