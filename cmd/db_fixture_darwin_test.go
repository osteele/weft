package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/app/dbwatch"
)

func TestCommandDBFixturesUnderNoisyTemporaryDirectory(t *testing.T) {
	if os.Getenv("WEFT_CMD_DB_FIXTURE_CHILD") != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCommandDBFixturesUnderNoisyTemporaryDirectory$", "-test.count=1")
		child.Env = append(os.Environ(), "WEFT_CMD_DB_FIXTURE_CHILD=1")
		if output, err := child.CombinedOutput(); err != nil {
			t.Fatalf("isolated native command fixtures: %v\n%s", err, output)
		}
		return
	}
	// Only the child receives this irreversible hard limit. Its fixtures must
	// remain watchable without opening unrelated files from the shared TMPDIR.
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &syscall.Rlimit{Cur: 128, Max: 128}); err != nil {
		t.Fatal(err)
	}
	noise := t.TempDir()
	t.Setenv("TMPDIR", noise)
	for i := range 400 {
		if err := os.WriteFile(filepath.Join(noise, fmt.Sprintf("unrelated-%04d", i)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fixtures := []struct {
		name string
		open func(*testing.T) *sql.DB
	}{
		{"daemon", setupDaemonTestDB},
		{"failed_job", func(t *testing.T) *sql.DB {
			database, _ := recordFailedJob(t, "native-noisy-root")
			return database
		}},
	}
	for _, fixture := range fixtures {
		t.Run(fixture.name, func(t *testing.T) {
			database := fixture.open(t)
			source, err := dbwatch.OpenChangeSource()
			if err != nil {
				t.Fatalf("open native DB change source: %v", err)
			}
			defer source.Close()
			if _, err := database.Exec("CREATE TABLE native_fixture_notification (id INTEGER)"); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			changed, err := source.Wait(ctx, 0)
			if err != nil || !changed {
				t.Fatalf("native SQLite write notification: changed=%v err=%v", changed, err)
			}
		})
	}
}
