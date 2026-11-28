package db

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/db/migrations"
)

func TestBackupBeforeMigrationHeadroomWarningIsBestEffort(t *testing.T) {
	for _, tc := range []struct {
		name      string
		available int64
		probeErr  error
		wantState string
	}{
		{name: "sufficient", available: math.MaxInt64},
		{name: "low", available: 0, wantState: "low"},
		{name: "unknown", probeErr: fmt.Errorf("statfs unavailable"), wantState: "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbFile := filepath.Join(t.TempDir(), "jobs.db")
			seedCurrentTestDBFile(t, dbFile)
			restorePath := SetDBPath(dbFile)
			t.Cleanup(restorePath)
			var logged bytes.Buffer
			previousLogger := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logged, nil)))
			t.Cleanup(func() { slog.SetDefault(previousLogger) })
			previousProbe := snapshotHeadroomProbe
			snapshotHeadroomProbe = func(destination string) snapshotHeadroomObservation {
				return snapshotHeadroomObservation{filesystemPath: filepath.Dir(destination), availableBytes: tc.available, err: tc.probeErr}
			}
			t.Cleanup(func() { snapshotHeadroomProbe = previousProbe })
			lock, err := acquireMigrationLock()
			if err != nil {
				t.Fatal(err)
			}
			defer lock.release()
			database, err := sql.Open("sqlite", fmt.Sprintf("file:%s", dbFile))
			if err != nil {
				t.Fatal(err)
			}
			defer database.Close()
			_, path, err := backupBeforeMigration(t.Context(), database, int(migrations.Target()))
			if err != nil {
				t.Fatalf("backupBeforeMigration: %v", err)
			}
			version, err := readRecoveryCopyVersion(t.Context(), path)
			if err != nil || version != migrations.Target() {
				t.Fatalf("recovery copy schema = %d, %v; want intact schema %d", version, err, migrations.Target())
			}
			if tc.wantState == "" {
				if logged.Len() != 0 {
					t.Fatalf("unexpected headroom warning with sufficient capacity: %s", logged.Bytes())
				}
				return
			}
			var warning struct {
				State     string `json:"measurement_status"`
				Available *int64 `json:"available_bytes"`
				Estimate  *int64 `json:"estimated_snapshot_bytes"`
			}
			if err := json.Unmarshal(logged.Bytes(), &warning); err != nil {
				t.Fatal(err)
			}
			if warning.State != tc.wantState || warning.Estimate == nil || *warning.Estimate <= 0 {
				t.Fatalf("headroom warning = %+v", warning)
			}
			if tc.probeErr != nil {
				if warning.Available != nil {
					t.Fatalf("unknown capacity reported as %d bytes", *warning.Available)
				}
			} else if warning.Available == nil || *warning.Available != tc.available {
				t.Fatalf("low warning lost measured capacity: %+v", warning)
			}
		})
	}
}

func TestObserveSnapshotHeadroomUsesNearestExistingDestinationParent(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "not-created", "deeper", "snapshot.db")
	observation := observeSnapshotHeadroom(destination)
	if observation.err != nil {
		t.Fatalf("observe destination filesystem: %v", observation.err)
	}
	if observation.filesystemPath != root {
		t.Fatalf("filesystem path = %q, want nearest existing parent %q", observation.filesystemPath, root)
	}
	if observation.availableBytes < 0 {
		t.Fatalf("available bytes = %d, want nonnegative measurement", observation.availableBytes)
	}
	if _, err := os.Stat(filepath.Dir(destination)); !os.IsNotExist(err) {
		t.Fatalf("headroom probe created destination directories: %v", err)
	}
}

func TestSnapshotEstimateBytesSaturatesWithoutOverflow(t *testing.T) {
	for _, tc := range []struct {
		size int64
		want int64
	}{
		{size: 0, want: 0},
		{size: 1024, want: 2048},
		{size: math.MaxInt64 / 2, want: (math.MaxInt64 / 2) * 2},
		{size: math.MaxInt64/2 + 1, want: math.MaxInt64},
		{size: math.MaxInt64, want: math.MaxInt64},
	} {
		if got := snapshotEstimateBytes(tc.size); got != tc.want {
			t.Errorf("estimate for %d bytes = %d, want %d", tc.size, got, tc.want)
		}
	}
}

func TestCapacityBytesHandlesOverflowBoundaries(t *testing.T) {
	if got, err := capacityBytes(uint64(math.MaxInt64/4096), 4096); err != nil || got != (math.MaxInt64/4096)*4096 {
		t.Fatalf("largest representable capacity = %d, %v", got, err)
	}
	if _, err := capacityBytes(uint64(math.MaxInt64/4096+1), 4096); err == nil {
		t.Fatal("overflowing capacity was accepted")
	}
	if _, err := capacityBytes(1, 0); err == nil {
		t.Fatal("invalid block size was accepted")
	}
}
