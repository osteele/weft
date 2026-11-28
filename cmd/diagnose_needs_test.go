package cmd

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/spf13/cobra"
)

func TestDiagnoseJobShowsUnknownNeedsAdmission(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "jobs.db")
	restoreDB := db.SetDBPath(dbPath)
	t.Cleanup(restoreDB)
	database, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "needs diagnostic", "")
	if err != nil {
		database.Close()
		t.Fatal(err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{"asset:pending"}); err != nil {
		database.Close()
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	cfgPath := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(cfgPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	restoreConfig := config.SetConfigPathsForTesting(cfgPath, filepath.Join(filepath.Dir(cfgPath), "config.yaml"))
	t.Cleanup(restoreConfig)
	previous := diagnoseNeedsClassify
	diagnoseNeedsClassify = func(context.Context, *sql.DB, *r2.Client, *db.Job) ([]cloud.CloudNeed, error) {
		return nil, errors.New("probe deadline exceeded")
	}
	t.Cleanup(func() { diagnoseNeedsClassify = previous })

	command := &cobra.Command{}
	command.SetContext(context.Background())
	var runErr error
	out := captureStdout(t, func() {
		runErr = runJobDiagnose(command, []string{fmt.Sprintf("wj%d", jobID)})
	})
	if runErr != nil {
		t.Fatalf("runJobDiagnose: %v", runErr)
	}
	if !strings.Contains(out, "Needs admission: unknown (probe deadline exceeded)") {
		t.Fatalf("diagnose output missing unknown needs-admission line:\n%s", out)
	}
}
