package ops

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	srcsync "github.com/osteele/weft/internal/sync"
)

func TestUnclassifiedPinnedSlurmJobCannotBypassCanonicalNeeds(t *testing.T) {
	database := db.SetupTestDB(t)
	// A genuine repo-rooted project identity: the dispatch pass syncs the
	// job's live tree under job-bound publication-use holds, and the store
	// refuses a job whose row has no verified canonical project_root, so the
	// fixture must submit from a real project exactly as a production
	// submission does.
	directory := dispatchProjectDir(t)
	if err := os.WriteFile(filepath.Join(directory, "source.txt"), []byte("submitted source\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	manifest, temporaries, err := srcsync.BuildCloudSourceManifestForInputsAndCommands(context.Background(), database, directory, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, path := range temporaries {
			_ = os.Remove(path)
		}
	})
	pin := &db.JobSourcePinMetadata{Hash: manifest.Hash}
	for _, root := range manifest.Roots {
		pin.Roots = append(pin.Roots, db.JobSourcePinRootMetadata{
			LocalPath: root.LocalPath, MountBasename: root.MountBasename, MountRel: root.MountRel,
			Hash: root.Hash, R2Key: root.R2Key, SizeBytes: root.SizeBytes, Blobs: root.Blobs,
		})
	}
	content := []byte("required artifact")
	if err := db.UpsertNamedAsset(database, db.NamedAsset{
		Name: "slurm-discovery-input", ContentHash: fmt.Sprintf("%x", sha256.Sum256(content)),
		SizeBytes: int64(len(content)), TargetPath: "input/probe.bin",
	}); err != nil {
		t.Fatal(err)
	}
	id, err := RecordQueuedJob(database, QueueJobParams{
		Host: "host-alpha", WorkingDir: directory, Command: "cat input/probe.bin",
		Project:  filepath.Base(directory),
		Needs:    []string{"asset:slurm-discovery-input"},
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Hash: manifest.Hash, Pin: pin}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Legacy rows decode to queue-runner until the configured host is resolved.
	if _, err := database.Exec(`UPDATE jobs SET backend = '' WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	before, err := db.GetJobByID(database, id)
	if err != nil || before == nil || before.Backend != db.BackendQueueRunner {
		t.Fatalf("fixture did not exercise the legacy backend fallback: %+v, %v", before, err)
	}
	if before.Metadata == nil || before.Metadata.Source == nil || before.Metadata.Source.Pin == nil || before.Metadata.Source.Pin.Hash != manifest.Hash {
		t.Fatalf("fixture lost its submitted source closure: %+v", before.Metadata)
	}
	configPath := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(configPath, []byte("[hosts.host-alpha]\nbackend = \"slurm\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(config.SetConfigPathsForTesting(configPath, ""))
	oldConfig := loadQueueConfig
	loadQueueConfig = config.Load
	t.Cleanup(func() { loadQueueConfig = oldConfig })
	t.Cleanup(srcsync.SetSyncFunc(func(string, string, string, []string) error { return nil }))
	probeFailure := errors.New("canonical destination could not be inspected")
	oldProbe := probeRemoteNeedsStateFunc
	probeRemoteNeedsStateFunc = func(string, []pendingNeed, time.Duration) (map[needStateKey]remoteNeedState, error) {
		return nil, probeFailure
	}
	t.Cleanup(func() { probeRemoteNeedsStateFunc = oldProbe })
	submitted := false
	mockSSHFunc(t, func(_ string, command string) (string, string, int) {
		if strings.Contains(command, "__WEFT_NO_STATE_FILE__") {
			return currentRunnerStateJSON + "\n", "", 0
		}
		if strings.Contains(command, "sbatch") {
			submitted = true
			return "Submitted batch job 12345\n", "", 0
		}
		return "", "", 0
	})
	ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "host-alpha", time.Second, time.Second, slog.Default())
	if err == nil || ensured != 0 || submitted {
		t.Fatalf("unverified canonical input reached Slurm: ensured=%d submitted=%v err=%v", ensured, submitted, err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if job.LastSyncedStatus != "" {
		t.Fatalf("unverified canonical input was marked dispatched: backend=%q synced=%q", job.Backend, job.LastSyncedStatus)
	}
	var detail string
	if err := database.QueryRow(`SELECT detail FROM lifecycle_events WHERE job_id = ? AND event_kind = ? ORDER BY id DESC LIMIT 1`,
		id, db.EventQueueDispatchFailed).Scan(&detail); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(detail, probeFailure.Error()) {
		t.Fatalf("fixture did not reach the failed canonical probe: %q", detail)
	}
	// Synced rows may still carry the queue-runner fallback. The stager's
	// selected host backend, not that row default, determines its destination.
	blocked := stageArtifactNeedsForHost(database, "host-alpha", db.BackendSlurm, []*db.Job{before}, time.Second, defaultR2Client, nil)
	if !errors.Is(blocked[id], probeFailure) {
		t.Fatalf("recorded queue default bypassed Slurm canonical readiness: %v", blocked[id])
	}
}
