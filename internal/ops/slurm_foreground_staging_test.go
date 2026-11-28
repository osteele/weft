package ops

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
)

func TestForegroundSlurmAdmissionRequiresSourcesAndCanonicalInput(t *testing.T) {
	for _, failure := range []string{"", "source", "probe"} {
		name := failure
		if name == "" {
			name = "source-only command is admitted"
		}
		t.Run(name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			home := t.TempDir()
			t.Setenv("HOME", home)
			directory := filepath.Join(home, "project")
			inputPath := filepath.Join(directory, "input", "value.txt")
			// A genuine repo-rooted project identity: the Slurm admission
			// path syncs the live tree under job-bound publication-use
			// holds, which refuse a job whose row has no verified canonical
			// project_root, so the fixture must submit from a real project
			// exactly as a production submission does.
			if err := os.MkdirAll(filepath.Join(directory, ".git"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Dir(inputPath), 0o755); err != nil {
				t.Fatal(err)
			}
			body := []byte("recorded canonical input\n")
			for path, data := range map[string][]byte{
				inputPath:                              body,
				filepath.Join(directory, "main.py"):    []byte("print('ready')\n"),
				filepath.Join(directory, ".gitignore"): []byte("/input/\n"),
			} {
				if err := os.WriteFile(path, data, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			const assetName = "foreground-input"
			if err := db.UpsertNamedAsset(database, db.NamedAsset{
				Name: assetName, ContentHash: fmt.Sprintf("%x", sha256.Sum256(body)),
				SizeBytes: int64(len(body)), TargetPath: "input/value.txt",
			}); err != nil {
				t.Fatal(err)
			}
			marker := artifacts.NamedAssetSatisfiedFile(filepath.Join(home, ".cache", "weft", "logs"), assetName)
			if err := os.MkdirAll(filepath.Dir(marker), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(marker, []byte("0\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			configPath := filepath.Join(t.TempDir(), "config.toml")
			if err := os.WriteFile(configPath, []byte("[hosts.host-alpha]\nbackend = \"slurm\"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(config.SetConfigPathsForTesting(configPath, ""))
			oldLoad := loadQueueConfig
			loadQueueConfig = config.Load
			t.Cleanup(func() { loadQueueConfig = oldLoad })

			sourceErr := errors.New("source transport refused")
			probeErr := errors.New("canonical destination inspection unavailable")
			sourceSynced, submissions := false, 0
			t.Cleanup(srcsync.SetSyncFunc(func(string, string, string, []string) error {
				sourceSynced = true
				if failure == "source" {
					return sourceErr
				}
				if failure == "probe" {
					return os.Remove(inputPath)
				}
				return nil
			}))
			t.Cleanup(ssh.SetRunner(func(host, command string) (string, string, error) {
				if host != "host-alpha" {
					t.Fatalf("unexpected external target %q", host)
				}
				if strings.HasPrefix(command, "sbatch ") {
					submissions++
					if !sourceSynced {
						t.Error("Slurm admission preceded source synchronization")
					}
					got, err := os.ReadFile(inputPath)
					if err != nil || string(got) != string(body) {
						t.Errorf("canonical bytes at Slurm admission = %q, err=%v", got, err)
					}
					return "12345\n", "", nil
				}
				if failure == "probe" && sourceSynced && strings.Contains(command, "statsz()") {
					return "", "", probeErr
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "bash", "-c", command)
				out, err := cmd.CombinedOutput()
				return string(out), "", err
			}))

			needs := []string{"asset:" + assetName}
			if failure == "" {
				needs = nil
			}
			result, err := QueueJob(database, QueueJobParams{
				Host: "host-alpha", WorkingDir: directory, Command: "cat input/value.txt",
				Needs: needs,
			}, ExecuteOptions{Timeout: time.Second})
			if failure == "" {
				if err != nil || !result.Success || submissions != 1 {
					t.Fatalf("verified foreground admission: result=%+v submissions=%d err=%v", result, submissions, err)
				}
				return
			}
			wantErr := sourceErr
			if failure == "probe" {
				wantErr = probeErr
			}
			if err == nil || !strings.Contains(err.Error(), wantErr.Error()) || submissions != 0 {
				t.Fatalf("unsafe foreground admission: submissions=%d err=%v, want refusal caused by %v", submissions, err, wantErr)
			}
			var jobID int64
			if err := database.QueryRow(`SELECT id FROM job_status WHERE host = ?`, "host-alpha").Scan(&jobID); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.Status != db.StatusQueued || job.RemoteID != "" || job.EndTime != nil {
				t.Fatalf("refused foreground admission changed execution state: %+v", job)
			}
		})
	}
}
