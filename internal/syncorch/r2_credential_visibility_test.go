package syncorch

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	weftlogging "github.com/osteele/weft/internal/logging"
)

// brokenR2Fixture configures a results bucket whose access key references a
// name the store cannot serve, and isolates the store in a file backend so the
// failure is deterministic on any machine.
func brokenR2Fixture(t *testing.T) *config.Config {
	t.Helper()
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	cfg := &config.Config{}
	cfg.R2 = config.R2Config{
		AccountID:       "acct-test",
		Bucket:          "weft-results",
		AccessKeyID:     "secret:r2-access-key-id",
		SecretAccessKey: "secret:r2-secret-access-key",
	}
	return cfg
}

func captureWarnings(t *testing.T) *weftlogging.CapturingHandler {
	t.Helper()
	prev := slog.Default()
	capture := weftlogging.NewCapturingHandler(slog.LevelWarn)
	slog.SetDefault(slog.New(capture))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return capture
}

// A configured R2 source whose credential reference is broken must be visible
// from the public sync loop with Verbose=false — through result.Warnings (the
// channel daemon/status callers already render) and a structured warning —
// while the round still completes for unrelated providers instead of aborting
// or pretending R2 evidence was checked.
func TestSyncCloudBrokenR2ReferenceIsVisibleWithoutVerbose(t *testing.T) {
	database := db.SetupTestDB(t)
	cfg := brokenR2Fixture(t)
	capture := captureWarnings(t)

	result := SyncCloud(cfg, database, CloudSyncOptions{
		Verbose:      false,
		DisableLease: true,
		Clients:      []any{emptyCloudClient{}},
	})
	if !result.Completed {
		t.Fatal("sync round should complete for the unrelated providers despite the broken R2 reference")
	}
	joined := strings.Join(result.Warnings, "\n")
	if !strings.Contains(joined, "r2-access-key-id") {
		t.Fatalf("result.Warnings never name the broken R2 reference: %v", result.Warnings)
	}
	if !strings.Contains(joined, "r2.access_key_id") {
		t.Fatalf("result.Warnings never name the broken field: %v", result.Warnings)
	}
	found := false
	for _, message := range capture.Messages() {
		if strings.Contains(message, "R2 credential resolution failed") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no structured warning for the broken R2 credentials: %v", capture.Messages())
	}
}

// With broken R2 credentials the results sync must not report fabricated
// completion or absence for jobs whose evidence lives in R2: the stuck job
// stays untouched, and the caller learns why from a structured warning even at
// Verbose=false.
func TestSyncCloudJobResultsBrokenR2ReferenceKeepsStuckJobUntouched(t *testing.T) {
	database := db.SetupTestDB(t)
	cfg := brokenR2Fixture(t)
	capture := captureWarnings(t)

	// A terminal launch whose job attempt never reached a terminal status:
	// without working R2 credentials nobody may decide the job is completed —
	// or dead — from the missing evidence.
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, tombstoned) VALUES (1, '/tmp', 'python train.py', 0)`); err != nil {
		t.Fatalf("create job: %v", err)
	}
	if _, err := db.CreateAttempt(database, 1, "", &launchID, db.StatusRunning); err != nil {
		t.Fatalf("create attempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = 1 AND end_time IS NULL`, time.Now().Unix()); err != nil {
		t.Fatalf("start attempt: %v", err)
	}

	updated := SyncCloudJobResults(context.Background(), cfg, database, false)
	if updated != 0 {
		t.Fatalf("updated = %d, want 0 when R2 credentials are broken", updated)
	}
	var status string
	if err := database.QueryRow(`SELECT status FROM job_attempts WHERE job_id = 1 ORDER BY id DESC LIMIT 1`).Scan(&status); err != nil {
		t.Fatalf("read attempt: %v", err)
	}
	if status != db.StatusRunning {
		t.Fatalf("attempt status = %q, want %q: broken R2 credentials must not fabricate completion or death", status, db.StatusRunning)
	}
	found := false
	for _, message := range capture.Messages() {
		if strings.Contains(message, "R2 credential resolution failed") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no structured warning for the broken R2 credentials: %v", capture.Messages())
	}
}

// The targeted caller (used by display commands) must expose the same
// nonverbose diagnostic instead of returning a silent zero.
func TestSyncTargetedCloudJobResultsBrokenR2ReferenceWarns(t *testing.T) {
	database := db.SetupTestDB(t)
	cfg := brokenR2Fixture(t)
	capture := captureWarnings(t)

	updated := SyncTargetedCloudJobResults(context.Background(), cfg, database, []int64{1}, false)
	if updated != 0 {
		t.Fatalf("updated = %d, want 0 when R2 credentials are broken", updated)
	}
	found := false
	for _, message := range capture.Messages() {
		if strings.Contains(message, "R2 credentials unavailable") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no structured warning for the broken R2 credentials: %v", capture.Messages())
	}
}

// An unreadable credential source (the store cannot be opened at all) is the
// other half of the finding: it must be visible too, not skipped silently.
func TestSyncCloudUnreadableStoreIsVisibleWithoutVerbose(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	storePath := filepath.Join(t.TempDir(), "store-dir")
	if err := os.Mkdir(storePath, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WEFT_SECRET_STORE", storePath)
	cfg := &config.Config{}
	cfg.R2 = config.R2Config{
		AccountID:       "acct-test",
		Bucket:          "weft-results",
		AccessKeyID:     "secret:r2-access-key-id",
		SecretAccessKey: "secret:r2-secret-access-key",
	}
	capture := captureWarnings(t)

	result := SyncCloud(cfg, database, CloudSyncOptions{
		Verbose:      false,
		DisableLease: true,
		Clients:      []any{emptyCloudClient{}},
	})
	joined := strings.Join(result.Warnings, "\n")
	if !strings.Contains(joined, "R2 credentials") {
		t.Fatalf("result.Warnings never mention the unreadable store: %v", result.Warnings)
	}
	found := false
	for _, message := range capture.Messages() {
		if strings.Contains(message, "R2 credential resolution failed") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no structured warning for the unreadable store: %v", capture.Messages())
	}
}
