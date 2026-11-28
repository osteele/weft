package artifacts

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ssh"
)

func TestFetchJobManifestRetainedBytesKeepLogicalPath(t *testing.T) {
	cache := isolateCacheRoot(t)
	root := t.TempDir()
	source := filepath.Join(root, "retained-result.json")
	if err := os.WriteFile(source, []byte("attempt result"), 0o600); err != nil {
		t.Fatal(err)
	}
	const logical = ".agent-execution/offload/result.json"
	response := CustodyManifest{
		Version: 1, JobID: 42, RunID: 81, Retained: true,
		Manifest: Manifest{JobID: 42, ArtifactRoot: "/removed/source", Artifacts: []ArtifactSpec{{Name: "result", Path: logical}}},
		Sources:  map[string]string{logical: source},
	}
	data, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}
	stubSSH(t, string(data), "", nil)
	runID := int64(81)
	job := &db.Job{ID: 42, Host: "host-alpha", LatestRunID: &runID}
	manifest, sources, err := fetchJobManifest(job, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	spec := manifest.Artifacts[0]
	stored, size, _, err := copyRemoteArtifact(job, spec, artifactSourcePath(manifest.ArtifactRoot, spec, sources), cache,
		func(remote, _ string, local string) error { return CopyLocalArtifactBody(remote, local) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if size != int64(len("attempt result")) {
		t.Fatalf("wrong cached size: %d", size)
	}
	content, err := os.ReadFile(filepath.Join(cache, stored))
	if err != nil || string(content) != "attempt result" {
		t.Fatalf("cached bytes = %q, %v", content, err)
	}
}

func TestFetchJobManifestUnknownCustodyDoesNotUseOriginals(t *testing.T) {
	for _, response := range []string{
		`not JSON`,
		`{"version":2,"job_id":42,"run_id":81}`,
		`{"version":1,"job_id":42,"run_id":80}`,
		`{"version":1,"job_id":42,"run_id":81,"retained":true,"manifest":{"job_id":42,"artifacts":[{"path":"result"}]}}`,
		`{"version":1,"job_id":42,"run_id":81,"retained":true,"manifest":{"job_id":42,"artifacts":[{"path":"result"}]},"sources":{"result":"relative/path"}}`,
	} {
		t.Run(response, func(t *testing.T) {
			stubSSH(t, response, "", nil)
			runID := int64(81)
			_, _, err := fetchJobManifest(&db.Job{ID: 42, Host: "host-alpha", LatestRunID: &runID}, time.Second)
			if !errors.Is(err, ErrCustodyUnavailable) || errors.Is(err, ErrManifestMissing) {
				t.Fatalf("invalid ownership = %v, want custody failure, not missing manifest", err)
			}
		})
	}
}

func TestFetchJobManifestConfirmedNoCustodyUsesHostManifest(t *testing.T) {
	t.Cleanup(ssh.SetRunner(func(_ string, command string) (string, string, error) {
		if command == "~/.cache/weft/bin/weft-agent artifact-custody 42 81" {
			return `{"version":1,"job_id":42,"run_id":81,"retained":false}`, "", nil
		}
		return `{"job_id":42,"artifact_root":"/host/snapshot","artifacts":[{"path":"result.json"}]}`, "", nil
	}))
	runID := int64(81)
	manifest, sources, err := fetchJobManifest(&db.Job{ID: 42, Host: "host-alpha", LatestRunID: &runID}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := artifactSourcePath(manifest.ArtifactRoot, manifest.Artifacts[0], sources); got != "/host/snapshot/result.json" {
		t.Fatalf("host snapshot source = %q", got)
	}
}

func TestFetchJobManifestTransportFailurePreservesUnknown(t *testing.T) {
	transport := errors.New("connection interrupted")
	stubSSH(t, "", "SSH failed", transport)
	runID := int64(81)
	_, _, err := fetchJobManifest(&db.Job{ID: 42, Host: "host-alpha", LatestRunID: &runID}, time.Second)
	if !errors.Is(err, transport) || !errors.Is(err, ErrCustodyUnavailable) || errors.Is(err, ErrManifestMissing) {
		t.Fatalf("transport error misclassified: %v", err)
	}
}

func TestHostSyncRegistersFrozenCustodyWithoutBodyTransfer(t *testing.T) {
	for _, tc := range []struct {
		name string
		sync func(*sql.DB, *db.Job, time.Duration) (SyncResult, error)
	}{
		{name: "SyncJob", sync: SyncJob},
		{name: "SyncOutstandingJob", sync: SyncOutstandingJob},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			t.Setenv("XDG_CACHE_HOME", t.TempDir())
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueued(database, "host-alpha", "/mutable/workdir", "true", "custody registration")
			if err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil || job.LatestRunID == nil {
				t.Fatalf("job = %+v, %v", job, err)
			}
			runID := *job.LatestRunID
			const logical = "output/result.bin"
			const retained = "/retained/attempt/result.bin"
			response := CustodyManifest{
				Version: 1, JobID: jobID, RunID: runID, Retained: true,
				Manifest: Manifest{JobID: jobID, ArtifactRoot: "/mutable/workdir", Artifacts: []ArtifactSpec{{Path: logical}}},
				Sources:  map[string]string{logical: retained},
			}
			data, err := json.Marshal(response)
			if err != nil {
				t.Fatal(err)
			}
			stubSSH(t, string(data), "", nil)
			result, err := tc.sync(database, job, time.Second)
			if err != nil || result.Added != 1 || result.Downloaded != 0 || result.DownloadedBytes != 0 {
				t.Fatalf("sync = %+v, %v; want metadata-only registration", result, err)
			}
			rows, err := db.ListArtifactsByRun(database, runID)
			if err != nil || len(rows) != 1 {
				t.Fatalf("rows = %+v, %v", rows, err)
			}
			if rows[0].StoredPath != "" || rows[0].SizeBytes != -1 || rows[0].SHA256 != "" {
				t.Fatalf("custody registration fabricated local identity: %+v", rows[0])
			}
			locator, err := db.ArtifactRemoteCopyForPath(database, jobID, runID, logical)
			if err != nil || locator == nil || locator.Host != "host-alpha" || locator.RemotePath != retained || locator.SizeBytes != -1 {
				t.Fatalf("host locator = %+v, %v", locator, err)
			}
			root, err := ArtifactCacheDir()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(root, LocalAttemptStoredPath(jobID, runID, logical))); !os.IsNotExist(err) {
				t.Fatalf("host registration fetched a body: %v", err)
			}
			if tc.name == "SyncOutstandingJob" {
				again, err := tc.sync(database, job, time.Second)
				if err != nil || again.Added != 0 || again.Skipped != 1 || again.Downloaded != 0 {
					t.Fatalf("second outstanding sync = %+v, %v; want existing durable registration skipped", again, err)
				}
			}
		})
	}
}
