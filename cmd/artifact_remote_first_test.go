package cmd

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/ssh"
	"github.com/spf13/cobra"
)

func TestRemoteFirstAdmissionBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name         string
		entryLimit   int64
		observedSize int64
		wantCached   bool
	}{
		{name: "entry boundary is inclusive", entryLimit: 4, observedSize: 4, wantCached: true},
		{name: "over entry limit", entryLimit: 4, observedSize: 5},
		{name: "unknown size is not zero", entryLimit: 4, observedSize: -1},
		{name: "zero entry limit disables admission", entryLimit: 0, observedSize: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			setCacheConfig(t, 0, tc.entryLimit)
			database, job, runID := setupCompletedCacheJob(t)
			const rel = "output/boundary.bin"
			body := []byte("four")
			if tc.observedSize > int64(len(body)) {
				body = append(body, '!')
			}
			key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
			store := &countingCloudArtifactStore{fakeCloudArtifactStore: &fakeCloudArtifactStore{
				objects: map[string][]byte{
					r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"path":"` + rel + `"}]}`),
					key: body,
				},
				listObjectsByPrefix: map[string][]r2.ObjectInfo{
					key: {{Key: key, SizeBytes: tc.observedSize}},
				},
			}}

			result, err := syncCloudJobArtifactsWithStore(database, store, job)
			if err != nil {
				t.Fatalf("sync: %v", err)
			}
			wantDownloads := 0
			if tc.wantCached {
				wantDownloads = 1
			}
			if result.Added != 1 || result.Downloaded != wantDownloads {
				t.Fatalf("sync = %+v, want one registration and %d downloads", result, wantDownloads)
			}
			if store.readerCalls != wantDownloads {
				t.Fatalf("body reads = %d, want %d", store.readerCalls, wantDownloads)
			}
			rows, err := db.ListArtifactsByRun(database, runID)
			if err != nil || len(rows) != 1 {
				t.Fatalf("rows = %+v, %v", rows, err)
			}
			cachePath := installedStorePath(t, job.ID, runID, rel)
			info, statErr := os.Stat(cachePath)
			if tc.wantCached {
				if statErr != nil || info.Size() != int64(len(body)) || rows[0].StoredPath == "" || rows[0].SHA256 == "" {
					t.Fatalf("boundary body was not cached with identity: row=%+v info=%v err=%v", rows[0], info, statErr)
				}
			} else {
				if !os.IsNotExist(statErr) || rows[0].StoredPath != "" || rows[0].SHA256 != "" {
					t.Fatalf("remote-first body gained local residency: row=%+v stat=%v", rows[0], statErr)
				}
				if tc.observedSize < 0 && rows[0].SizeBytes != -1 {
					t.Fatalf("unknown size recorded as %d", rows[0].SizeBytes)
				}
			}
		})
	}
}

func TestRemoteFirstRegistrationRefusesInsufficientBudgetHeadroom(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 8, 16)
	database, job, runID := setupCompletedCacheJob(t)
	source := filepath.Join(t.TempDir(), "resident.bin")
	if err := os.WriteFile(source, []byte("123456"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, "output/resident.bin", source); err != nil {
		t.Fatal(err)
	}

	const rel = "output/needs-four.bin"
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	store := &countingCloudArtifactStore{fakeCloudArtifactStore: &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"path":"` + rel + `"}]}`),
		key: []byte("four"),
	}}}
	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if result.Downloaded != 0 || store.readerCalls != 0 {
		t.Fatalf("two-byte headroom admitted a four-byte body: result=%+v reads=%d", result, store.readerCalls)
	}
	row, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
	if err != nil {
		t.Fatal(err)
	}
	if row.StoredPath != "" || row.SizeBytes != 4 {
		t.Fatalf("over-budget registration = %+v, want metadata-only with observed size", row)
	}
}

func TestDownloadCloudPrefixOverLimitLeavesWorkingTreeAndCacheEmpty(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 0, 4)
	database, job, runID := setupCompletedCacheJob(t)
	localDir := t.TempDir()
	const rel = "output/large.bin"
	body := "too-large"
	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	key := prefix + rel
	bodyReads := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprintf(w, `<?xml version="1.0"?><ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated><Contents><Key>%s</Key><Size>%d</Size></Contents></ListBucketResult>`, key, len(body))
			return
		}
		if req.URL.Path == "/test-bucket/"+key {
			bodyReads++
			_, _ = io.WriteString(w, body)
			return
		}
		http.NotFound(w, req)
	}))
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "fixture", SecretAccessKey: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := downloadCloudPrefix(database, client, prefix, localDir, job.ID, runID)
	if err != nil {
		t.Fatalf("downloadCloudPrefix: %v", err)
	}
	if result.Added != 1 || result.Downloaded != 0 || bodyReads != 0 {
		t.Fatalf("registration transferred the body: result=%+v reads=%d", result, bodyReads)
	}
	if _, err := os.Stat(filepath.Join(localDir, filepath.FromSlash(rel))); !os.IsNotExist(err) {
		t.Fatalf("working tree gained an unrequested body: %v", err)
	}
	if _, err := os.Stat(installedStorePath(t, job.ID, runID, rel)); !os.IsNotExist(err) {
		t.Fatalf("central cache gained an unrequested body: %v", err)
	}
	row, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
	if err != nil || row.StoredPath != "" {
		t.Fatalf("metadata registration = %+v, %v", row, err)
	}
}

func TestRecordedCacheMissRecoversOldAttemptWithNewerAttemptPresent(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 0, 0)
	database, job, oldRun := setupCompletedCacheJob(t)
	newRun, err := db.CreateAttempt(database, job.ID, "", nil, db.StatusCompleted)
	if err != nil {
		t.Fatal(err)
	}
	job, err = db.GetJobByID(database, job.ID)
	if err != nil || job.LatestRunID == nil || *job.LatestRunID != newRun {
		t.Fatalf("newer attempt fixture = %+v, %v", job, err)
	}
	const rel = "output/attempt.json"
	oldKey := r2keys.JobAttemptOutputsPrefix(job.ID, oldRun) + rel
	newKey := r2keys.JobAttemptOutputsPrefix(job.ID, newRun) + rel
	oldBody := []byte(`{"attempt":"old"}`)
	if err := registerRemoteOutputMetadata(database, job.ID, oldRun, "", rel, oldKey, int64(len(oldBody))); err != nil {
		t.Fatal(err)
	}
	store := &fakeCloudArtifactStore{objects: map[string][]byte{oldKey: oldBody, newKey: []byte(`{"attempt":"new"}`)}}
	rows, err := db.ListArtifactsByRun(database, oldRun)
	if err != nil || len(rows) != 1 {
		t.Fatalf("old rows = %+v, %v", rows, err)
	}
	dest := filepath.Join(t.TempDir(), "old.json")
	command := &cobra.Command{}
	command.SetOut(io.Discard)
	if err := deliverResolvedArtifact(command, database, store, job, cacheResolvedRows(rows)[0], func(string) (string, error) { return dest, nil }); err != nil {
		t.Fatalf("recover old attempt: %v", err)
	}
	got, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(got, oldBody) {
		t.Fatalf("recovered %q, %v; want exact old bytes %q", got, err, oldBody)
	}

	delete(store.objects, oldKey)
	fallbackDest := filepath.Join(t.TempDir(), "must-not-contain-new.json")
	oldOutput := artifactOutput
	artifactOutput = fallbackDest
	t.Cleanup(func() { artifactOutput = oldOutput })
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	if err := deliverArtifactToken(command, database, job.ID, job, rel, false, false); err == nil {
		t.Fatal("missing recorded old-attempt body silently fell back to the newer attempt")
	}
	if _, err := os.Stat(fallbackDest); !os.IsNotExist(err) {
		t.Fatalf("newer attempt was delivered after exact recovery failed: %v", err)
	}
}

func TestRecordedLegacyNULLAttemptDoesNotBecomeLatest(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 0, 0)
	database, job, currentRun := setupCompletedCacheJob(t)
	const rel = "output/legacy.txt"
	legacyKey := r2keys.JobAttemptOutputsPrefix(job.ID, 0) + rel
	if err := registerRemoteOutputMetadata(database, job.ID, 0, "", rel, legacyKey, 6); err != nil {
		t.Fatal(err)
	}
	legacy, err := db.FindArtifactByRunPath(database, job.ID, nil, rel, "")
	if err != nil {
		t.Fatalf("exact legacy lookup: %v", err)
	}
	if legacy.JobRunID != nil {
		t.Fatalf("legacy NULL attribution invented attempt %d", *legacy.JobRunID)
	}
	if _, err := db.FindArtifactByRunPath(database, job.ID, &currentRun, rel, ""); err == nil {
		t.Fatal("legacy registration was duplicated onto the current attempt")
	}
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		legacyKey: []byte("legacy"),
		r2keys.JobAttemptOutputsPrefix(job.ID, currentRun) + rel: []byte("newest"),
	}}
	dest := filepath.Join(t.TempDir(), "legacy.txt")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	command := &cobra.Command{}
	command.SetOut(io.Discard)
	if err := deliverArtifactToken(command, database, job.ID, job, rel, false, false); err != nil {
		t.Fatalf("recover legacy attempt: %v", err)
	}
	got, err := os.ReadFile(dest)
	if err != nil || string(got) != "legacy" {
		t.Fatalf("legacy recovery = %q, %v", got, err)
	}
}

func TestRecordedDirectoryLocatorRecoversContents(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 0, 0)
	database, job, runID := setupCompletedCacheJob(t)
	const rel = "output/tree"
	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	if err := registerRemoteOutputMetadata(database, job.ID, runID, "", rel, prefix, 6); err != nil {
		t.Fatal(err)
	}
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		prefix + "/a.txt":        []byte("alpha"),
		prefix + "/nested/b.txt": []byte("b"),
	}}
	rows, err := db.ListArtifactsByRun(database, runID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows = %+v, %v", rows, err)
	}
	dest := filepath.Join(t.TempDir(), "tree")
	command := &cobra.Command{}
	command.SetOut(io.Discard)
	if err := deliverResolvedArtifact(command, database, store, job, cacheResolvedRows(rows)[0], func(string) (string, error) { return dest, nil }); err != nil {
		t.Fatalf("recover directory: %v", err)
	}
	for child, want := range map[string]string{"a.txt": "alpha", filepath.Join("nested", "b.txt"): "b"} {
		got, err := os.ReadFile(filepath.Join(dest, child))
		if err != nil || string(got) != want {
			t.Fatalf("directory member %s = %q, %v; want %q", child, got, err, want)
		}
	}
}

func TestRecordedDigestMismatchIsSurfacedWithoutOverwritingIdentity(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 0, 0)
	database, job, runID := setupCompletedCacheJob(t)
	const rel = "output/identity.bin"
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	if err := registerRemoteOutputMetadata(database, job.ID, runID, "", rel, key, 4); err != nil {
		t.Fatal(err)
	}
	row, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
	if err != nil {
		t.Fatal(err)
	}
	row.SHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte("good")))
	if err := db.UpsertArtifactExact(database, *row); err != nil {
		t.Fatal(err)
	}
	store := &fakeCloudArtifactStore{objects: map[string][]byte{key: []byte("evil")}}
	command := &cobra.Command{}
	command.SetOut(io.Discard)
	err = deliverResolvedArtifact(command, database, store, job, cacheResolvedRows([]db.Artifact{*row})[0], func(string) (string, error) { return filepath.Join(t.TempDir(), "identity.bin"), nil })
	if err == nil || !strings.Contains(err.Error(), "SHA-256 mismatch") {
		t.Fatalf("mismatched recorded body error = %v", err)
	}
	after, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
	if err != nil || after.SHA256 != row.SHA256 {
		t.Fatalf("known digest was overwritten: before=%q after=%+v err=%v", row.SHA256, after, err)
	}
}

func TestHostFrozenCustodyRegistersThenExplicitlyRetrieves(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 0, 0)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/mutable/workdir", "true", "frozen custody")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job = %+v, %v", job, err)
	}
	runID := *job.LatestRunID
	const rel = "output/result.txt"
	const frozenPath = "/retained/attempt/result.txt"
	response := fmt.Sprintf(`{"version":1,"job_id":%d,"run_id":%d,"retained":true,"manifest":{"job_id":%d,"artifact_root":"/mutable/workdir","artifacts":[{"name":"result","path":"%s"}]},"sources":{"%s":"%s"}}`, jobID, runID, jobID, rel, rel, frozenPath)
	t.Cleanup(ssh.SetRunner(func(_ string, command string) (string, string, error) {
		if command != fmt.Sprintf("~/.cache/weft/bin/weft-agent artifact-custody %d %d", jobID, runID) {
			return "", "", fmt.Errorf("unexpected host command %q", command)
		}
		return response, "", nil
	}))
	result, err := artifacts.SyncJob(database, job, time.Second)
	if err != nil || result.Added != 1 || result.Downloaded != 0 {
		t.Fatalf("host registration = %+v, %v", result, err)
	}
	row, err := db.FindArtifactByRunPath(database, jobID, &runID, rel, "result")
	if err != nil || row.StoredPath != "" || row.SizeBytes != -1 {
		t.Fatalf("host metadata row = %+v, %v", row, err)
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, jobID, runID, rel)
	if err != nil || locator == nil || locator.Host != "host-alpha" || locator.RemotePath != frozenPath {
		t.Fatalf("host locator = %+v, %v", locator, err)
	}

	previousCopy := copyHostArtifact
	t.Cleanup(func() { copyHostArtifact = previousCopy })
	copyHostArtifact = func(remotePath, host, localPath string) error {
		if remotePath != frozenPath || host != "host-alpha" {
			return fmt.Errorf("wrong frozen source %s:%s", host, remotePath)
		}
		return os.WriteFile(localPath, []byte("frozen result"), 0o600)
	}
	dest := filepath.Join(t.TempDir(), "result.txt")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return nil }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	command := &cobra.Command{}
	command.SetOut(io.Discard)
	if err := deliverArtifactToken(command, database, jobID, job, "result", false, false); err != nil {
		t.Fatalf("explicit frozen-host retrieval: %v", err)
	}
	got, err := os.ReadFile(dest)
	if err != nil || string(got) != "frozen result" {
		t.Fatalf("frozen retrieval = %q, %v", got, err)
	}
	if row.StoredPath != "" {
		t.Fatalf("explicit host retrieval duplicated into central cache: %+v", row)
	}
}
