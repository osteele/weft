package cmd

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// wb306: a driver manifest written after every child still lags the attempt's
// final R2 inventory — the last child's files land after the manifest's final
// save. Sync must visit the union of declared artifacts and the selected
// attempt's listed outputs prefix, so a caller trusting sync cannot silently
// lose a completed result that only R2 holds.

func TestSyncCloudJobArtifactsWithStore_IncludesUnmanifestedAttemptOutputs(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, 1024)
	database, job := setupLaunchArtifactJobWithDB(t)

	// A superseded sibling attempt uploaded a same-named late file under its
	// own prefix; the selected attempt's sync must never merge its bytes.
	foreignRun, err := db.CreateAttempt(database, job.ID, "vastai:117301", nil, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	selectedRun, err := db.CreateAttempt(database, job.ID, "vastai:117302", nil, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if err := db.CloseAttempt(database, job.ID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}
	job, err = db.GetJobByID(database, job.ID)
	if err != nil || job == nil || job.LatestRunID == nil || *job.LatestRunID != selectedRun {
		t.Fatalf("selected attempt fixture = %+v, %v", job, err)
	}

	selectedPrefix := r2keys.JobAttemptOutputsPrefix(job.ID, selectedRun)
	foreignPrefix := r2keys.JobAttemptOutputsPrefix(job.ID, foreignRun)
	earlyRel := "output/exp586/collection/early-child/early_opt-1.3b-fp16_metrics.json"
	lateRel := "output/exp586/collection/late-child/late_opt-1.3b-fp16_fp8_e4m3_ab5cd5a38ab9456bb701d0eac6f5ce91_result.json"
	lateStatusRel := "output/exp586/collection/late-child/late_opt-1.3b-fp16_fp8_e4m3_ab5cd5a38ab9456bb701d0eac6f5ce91_run_status.json"
	lateLogRel := "output/exp586/collection/late-child/late_opt-1.3b-fp16_fp8_e4m3_ab5cd5a38ab9456bb701d0eac6f5ce91_driver.log"

	earlyBody := []byte(`{"children":["early-child"]}`)
	lateBody := []byte(`{"status":"completed","loss":0.25}`)
	lateStatusBody := []byte(`{"state":"done"}`)
	lateLogBody := []byte("driver log line\n")
	foreignBody := []byte(`{"attempt":"superseded"}`)

	// The manifest snapshot covers only the earlier child's metrics file; the
	// late result, its run status, and its nested log exist only in R2.
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptArtifactManifest(job.ID, selectedRun): []byte(fmt.Sprintf(
			`{"job_id":%d,"artifact_root":".","artifacts":[{"name":"metrics","path":"%s"}]}`, job.ID, earlyRel)),
		selectedPrefix + earlyRel:      earlyBody,
		selectedPrefix + lateRel:       lateBody,
		selectedPrefix + lateStatusRel: lateStatusBody,
		selectedPrefix + lateLogRel:    lateLogBody,
		foreignPrefix + lateRel:        foreignBody,
	}}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
	}
	if result.Added != 4 || result.Downloaded != 4 || result.Skipped != 0 {
		t.Fatalf("sync = %+v, want four registrations, four cache captures, zero skipped", result)
	}
	wantBytes := int64(len(earlyBody) + len(lateBody) + len(lateStatusBody) + len(lateLogBody))
	if result.DownloadedBytes != wantBytes {
		t.Fatalf("DownloadedBytes = %d, want %d", result.DownloadedBytes, wantBytes)
	}

	rows, err := db.ListArtifactsByRun(database, selectedRun)
	if err != nil {
		t.Fatal(err)
	}
	byPath := map[string]db.Artifact{}
	for _, row := range rows {
		byPath[row.Path] = row
	}
	if len(rows) != 4 {
		t.Fatalf("selected attempt rows = %+v, want exactly the declared and late outputs", rows)
	}
	lateRow, ok := byPath[lateRel]
	if !ok {
		t.Fatalf("late result %s was not registered: %+v", lateRel, rows)
	}
	if lateRow.SHA256 != fmt.Sprintf("%x", sha256.Sum256(lateBody)) || lateRow.SizeBytes != int64(len(lateBody)) {
		t.Fatalf("late row identity = %+v, want the collected bytes' digest and size", lateRow)
	}
	if lateRow.StoredPath == "" {
		t.Fatalf("late result has no cached body: %+v", lateRow)
	}
	for _, rel := range []string{earlyRel, lateStatusRel, lateLogRel} {
		if _, ok := byPath[rel]; !ok {
			t.Fatalf("output %s was not registered: %+v", rel, rows)
		}
	}

	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, selectedRun, lateRel)
	if err != nil || locator == nil {
		t.Fatalf("late result locator = %+v, %v", locator, err)
	}
	if locator.R2Key != selectedPrefix+lateRel {
		t.Fatalf("locator key = %q, want the selected attempt's object %q", locator.R2Key, selectedPrefix+lateRel)
	}

	foreignRows, err := db.ListArtifactsByRun(database, foreignRun)
	if err != nil || len(foreignRows) != 0 {
		t.Fatalf("foreign attempt rows = %+v, %v; want none", foreignRows, err)
	}
	cached, err := os.ReadFile(installedStorePath(t, job.ID, selectedRun, lateRel))
	if err != nil {
		t.Fatalf("late result was not cached: %v", err)
	}
	if !bytes.Equal(cached, lateBody) {
		t.Fatalf("cached late result = %q, want the selected attempt's exact bytes", cached)
	}
	if _, err := os.Stat(installedStorePath(t, job.ID, selectedRun, lateLogRel)); err != nil {
		t.Fatalf("nested late log was not cached at its relative path: %v", err)
	}
	if _, err := os.Stat(installedStorePath(t, job.ID, foreignRun, lateRel)); !os.IsNotExist(err) {
		t.Fatalf("foreign attempt bytes were cached: %v", err)
	}
}

// An outputs listing that failed leaves the attempt's inventory unknown: the
// declared artifacts still register, but the sync must not report a complete
// success that a caller could trust to have seen every R2 output.
func TestSyncCloudJobArtifactsWithStore_IncompleteInventoryIsNotCleanSuccess(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, 1024)
	database, job, runID := setupCompletedCacheJob(t)

	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	listErr := errors.New("R2 inventory unavailable")
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"path":"output/summary.json"}]}`),
			prefix + "output/summary.json":                   []byte(`{"ok":true}`),
			prefix + "output/late.json":                      []byte(`{"late":true}`),
		},
		listErrByPrefix: map[string]error{prefix: listErr},
	}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if !errors.Is(err, errCloudArtifactSyncIncomplete) || !errors.Is(err, listErr) {
		t.Fatalf("error = %v, want an incomplete sync retaining the listing cause", err)
	}
	if result.Added != 1 || result.Downloaded != 1 {
		t.Fatalf("result = %+v, want the declared output still registered and cached", result)
	}
	if _, err := db.FindArtifactByRunPath(database, job.ID, &runID, "output/late.json", ""); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unlisted late output was invented as a registration: %v", err)
	}
}

// A late output whose body transfer fails is registered with its observed
// metadata and reported as deferred; the sync must not count a cache capture
// that did not happen.
func TestSyncCloudJobArtifactsWithStore_DeferredLateCaptureIsReportedNotClaimed(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, 1024)
	database, job, runID := setupCompletedCacheJob(t)

	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	const lateRel = "output/late/final.json"
	transferErr := errors.New("R2 body transfer refused")
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"path":"output/early.txt"}]}`),
			prefix + "output/early.txt":                      []byte("early"),
			prefix + lateRel:                                 []byte(`{"final":true}`),
		},
		readerErr: map[string]error{prefix + lateRel: transferErr},
	}
	prevWarn := syncOutputWarnf
	var warnings strings.Builder
	syncOutputWarnf = func(format string, args ...any) { fmt.Fprintf(&warnings, format, args...) }
	t.Cleanup(func() { syncOutputWarnf = prevWarn })

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("optional late-body capture failure failed the metadata sync: %v", err)
	}
	if result.Added != 2 || result.Downloaded != 1 {
		t.Fatalf("result = %+v, want both registrations and only the early capture", result)
	}
	if !strings.Contains(warnings.String(), lateRel) || !strings.Contains(warnings.String(), transferErr.Error()) {
		t.Fatalf("deferred late capture was not reported: %q", warnings.String())
	}
	row, err := db.FindArtifactByRunPath(database, job.ID, &runID, lateRel, "")
	if err != nil || row == nil {
		t.Fatalf("late metadata row = %+v, %v", row, err)
	}
	if row.StoredPath != "" || row.SHA256 != "" || row.SizeBytes != int64(len(`{"final":true}`)) {
		t.Fatalf("deferred late row claimed residency: %+v", row)
	}
	if _, err := os.Stat(installedStorePath(t, job.ID, runID, lateRel)); !os.IsNotExist(err) {
		t.Fatalf("failed late capture published cache bytes: %v", err)
	}
}

func TestSyncCloudJobArtifactsWithStore_AuthoritativeBackingKeepsSiblingOutputs(t *testing.T) {
	for _, exact := range []bool{true, false} {
		t.Run(fmt.Sprintf("exact_output_%t", exact), func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			setCacheConfig(t, -1, 1024)
			database, job, runID := setupCompletedCacheJob(t)
			prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
			backing := r2keys.JobAttemptArtifactFilesPrefix(job.ID, runID) + "metrics.json"
			if exact {
				backing = prefix + "metrics.json"
			}
			store := &fakeCloudArtifactStore{objects: map[string][]byte{
				r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifact_root":".","artifacts":[{"name":"metrics","path":"metrics.json"}]}`),
				prefix + "a/metrics.json":                        []byte("first sibling"),
				backing:                                          []byte("authoritative"),
				prefix + "z/metrics.json":                        []byte("last sibling"),
			}}
			listed := []r2.ObjectInfo{{Key: prefix + "a/metrics.json", SizeBytes: 13}}
			if exact {
				listed = append(listed, r2.ObjectInfo{Key: backing, SizeBytes: 13})
			}
			listed = append(listed, r2.ObjectInfo{Key: prefix + "z/metrics.json", SizeBytes: 12})
			store.listObjectsByPrefix = map[string][]r2.ObjectInfo{prefix: listed}

			result, err := syncCloudJobArtifactsWithStore(database, store, job)
			if err != nil {
				t.Fatalf("authoritative backing did not resolve: %v", err)
			}
			if result.Added != 3 || result.Downloaded != 3 || result.Skipped != 0 {
				t.Fatalf("sync omitted or double-counted a backing: %+v", result)
			}
			for rel, want := range map[string]string{
				"a/metrics.json": "first sibling",
				"metrics.json":   "authoritative",
				"z/metrics.json": "last sibling",
			} {
				row, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
				if err != nil {
					t.Fatalf("output %s was omitted: %v", rel, err)
				}
				body, err := os.ReadFile(cachedBodyPath(t, row.StoredPath))
				if err != nil || string(body) != want {
					t.Fatalf("output %s body = %q, %v; want %q", rel, body, err, want)
				}
			}
		})
	}
}

func TestSyncCloudJobArtifactsWithStore_DeclaredDirectoryOwnsItsChildren(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, 1024)
	database, job, runID := setupCompletedCacheJob(t)
	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifact_root":".","artifacts":[{"name":"bundle","path":"output/bundle"}]}`),
		prefix + "output/bundle/part-1.json":             []byte("first child"),
		prefix + "output/bundle/part-2.log":              []byte("second child"),
		prefix + "output/late.json":                      []byte("late sibling"),
	}}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatal(err)
	}
	if result.Added != 2 || result.Downloaded != 1 || result.Skipped != 0 {
		t.Fatalf("directory children were revisited or the late sibling was omitted: %+v", result)
	}
	directory, err := db.FindArtifactByRunPath(database, job.ID, &runID, "output/bundle", "bundle")
	if err != nil || directory.StoredPath != "" {
		t.Fatalf("directory should remain registered on demand: %+v, %v", directory, err)
	}
	for _, rel := range []string{"output/bundle/part-1.json", "output/bundle/part-2.log"} {
		if _, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, ""); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("directory child %s was registered again: %v", rel, err)
		}
	}
	late, err := db.FindArtifactByRunPath(database, job.ID, &runID, "output/late.json", "")
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(cachedBodyPath(t, late.StoredPath))
	if err != nil || string(body) != "late sibling" {
		t.Fatalf("late sibling body = %q, %v", body, err)
	}
}
