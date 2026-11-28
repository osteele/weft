package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/spf13/cobra"
)

func headroomCacheFixture(t *testing.T) (*sql.DB, *db.Job, int64, []string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
	setCacheConfig(t, 1000, 0)
	database, job, runID := setupCompletedCacheJob(t)
	var paths []string
	for i := range 3 {
		rel := fmt.Sprintf("output/headroom-%d.txt", i)
		source := filepath.Join(t.TempDir(), "body")
		if err := os.WriteFile(source, []byte(fmt.Sprintf("%010d", i)), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
			t.Fatal(err)
		}
		if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{JobID: job.ID, AttemptID: runID, Path: rel, R2Key: r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel, SizeBytes: 10}); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, installedStorePath(t, job.ID, runID, rel))
	}
	oldJSON := artifactCacheJSON
	artifactCacheJSON = false
	t.Cleanup(func() { artifactCacheJSON = oldJSON })
	return database, job, runID, paths
}

func pruneWithHeadroom(t *testing.T, database *sql.DB, budget int64, bound int, reserve int64, observation func(string) (int64, error)) error {
	t.Helper()
	previous := artifactCacheAvailableBytes
	artifactCacheAvailableBytes = observation
	defer func() { artifactCacheAvailableBytes = previous }()
	command := &cobra.Command{}
	command.SetContext(context.Background())
	command.SetOut(io.Discard)
	command.SetErr(io.Discard)
	return pruneArtifactCacheWithReserve(command, database, budget, true, bound, reserve)
}

func retainedHeadroomFiles(t *testing.T, paths []string) int {
	t.Helper()
	count := 0
	for _, path := range paths {
		_, err := os.Stat(path)
		if err == nil {
			count++
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
	}
	return count
}

func TestPressureEvictionDoesNotInferPhysicalReclamation(t *testing.T) {
	database, job, runID, paths := headroomCacheFixture(t)
	if err := pruneWithHeadroom(t, database, 1000, 4, 75, func(string) (int64, error) { return 50, nil }); err != nil {
		t.Fatal(err)
	}
	if got := retainedHeadroomFiles(t, paths); got != 2 {
		t.Fatalf("unchanged filesystem availability should stop after one unlink; retained=%d", got)
	}
	for i := range 3 {
		row, err := db.FindArtifactByRunPath(database, job.ID, &runID, fmt.Sprintf("output/headroom-%d.txt", i), "")
		if err != nil || row == nil || row.SHA256 == "" || row.JobRunID == nil || *row.JobRunID != runID {
			t.Fatalf("eviction lost exact lineage: %+v %v", row, err)
		}
	}
}

func TestPressureReliefDoesNotOverrideCacheBudget(t *testing.T) {
	for _, restoresReserve := range []bool{false, true} {
		t.Run(fmt.Sprintf("reserve-restored-%t", restoresReserve), func(t *testing.T) {
			database, _, _, paths := headroomCacheFixture(t)
			calls := 0
			probe := func(string) (int64, error) {
				calls++
				if restoresReserve && calls > 1 {
					return 60, nil
				}
				return 50, nil
			}
			if err := pruneWithHeadroom(t, database, 10, 4, 55, probe); err != nil {
				t.Fatal(err)
			}
			if got := retainedHeadroomFiles(t, paths); got != 1 {
				t.Fatalf("normal byte budget was relaxed under pressure; retained=%d", got)
			}
		})
	}
}

func TestPressureEvictionRemainsBounded(t *testing.T) {
	database, _, _, paths := headroomCacheFixture(t)
	if err := pruneWithHeadroom(t, database, 1000, 1, 75, func(string) (int64, error) { return 50, nil }); err != nil {
		t.Fatal(err)
	}
	if got := retainedHeadroomFiles(t, paths); got != 2 {
		t.Fatalf("one-candidate bound removed more than one body: retained=%d", got)
	}
}

func TestUnknownSpaceDoesNotAuthorizePressureEviction(t *testing.T) {
	for _, negative := range []bool{false, true} {
		t.Run(fmt.Sprintf("negative-%t", negative), func(t *testing.T) {
			database, _, _, paths := headroomCacheFixture(t)
			probe := func(string) (int64, error) {
				if negative {
					return -1, nil
				}
				return 0, errors.New("filesystem measurement unavailable")
			}
			if err := pruneWithHeadroom(t, database, 1000, 4, 75, probe); err != nil {
				t.Fatal(err)
			}
			if got := retainedHeadroomFiles(t, paths); got != 3 {
				t.Fatalf("unknown evidence removed bodies: retained=%d", got)
			}
		})
	}
}

func TestLowHeadroomPreservesMetadataAndExplicitDestinationDelivery(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
	t.Setenv("XDG_DATA_HOME", filepath.Join(home, "data"))
	cfgPath := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(cfgPath, []byte("[data]\nartifact_cache_max_bytes = 1000\nartifact_cache_max_entry_bytes = 1000\nartifact_cache_min_free_bytes = 9223372036854775807\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(config.SetConfigPathsForTesting(cfgPath, ""))
	database, job, runID := setupCompletedCacheJob(t)
	const rel = "output/exact.txt"
	body := []byte("exact frozen output")
	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	store := &countingCloudArtifactStore{fakeCloudArtifactStore: &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"path":"` + rel + `"}]}`),
		prefix + rel: body,
	}}}
	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatal(err)
	}
	if result.Added != 1 || result.Downloaded != 0 || store.readerCalls != 0 {
		t.Fatalf("low headroom prevented metadata registration or fetched an optional body: %+v reads=%d", result, store.readerCalls)
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runID, rel)
	if err != nil || locator == nil || locator.R2Key != prefix+rel {
		t.Fatalf("exact attempt locator missing: %+v %v", locator, err)
	}
	destination := filepath.Join(t.TempDir(), "requested.txt")
	previousOutput, previousStore := artifactOutput, buildArtifactR2Client
	artifactOutput = destination
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { artifactOutput = previousOutput; buildArtifactR2Client = previousStore })
	command := &cobra.Command{}
	command.SetContext(context.Background())
	command.SetErr(io.Discard)
	command.SetOut(io.Discard)
	if err := deliverArtifactToken(command, database, job.ID, job, rel, false, false); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(destination); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("requested destination did not receive exact bytes: %q %v", got, err)
	}
	if _, err := os.Stat(installedStorePath(t, job.ID, runID, rel)); !os.IsNotExist(err) {
		t.Fatalf("low-space delivery created an optional central duplicate: %v", err)
	}
}
