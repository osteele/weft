package cmd

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

func TestJobWatchNeedsWritableDB(t *testing.T) {
	origGroupBy := listGroupBy
	t.Cleanup(func() {
		listGroupBy = origGroupBy
	})

	listGroupBy = "status"
	if !jobWatchNeedsWritableDB(true) {
		t.Fatal("expected grouped status TUI watch to require writable DB")
	}
	if jobWatchNeedsWritableDB(false) {
		t.Fatal("expected non-TUI watch to use read-only DB")
	}

	listGroupBy = ""
	if !jobWatchNeedsWritableDB(true) {
		t.Fatal("expected non-grouped TUI watch to require writable DB")
	}
}

func TestWatchJobIDsWaitForTerminal(t *testing.T) {
	// Run the command in a child so its stdout, signal handling, and flag
	// globals cannot leak into other command tests.
	if path := os.Getenv("WEFT_WATCH_TEST_DB"); path != "" {
		defer db.SetDBPath(path)()
		command := &cobra.Command{Use: "watch", RunE: runWatchCommand}
		configureWatchFlags(command)
		command.SetArgs(strings.Fields(os.Getenv("WEFT_WATCH_TEST_ARGS")))
		if err := command.Execute(); err != nil {
			t.Fatal(err)
		}
		return
	}
	for _, plain := range []bool{false, true} {
		t.Run(fmt.Sprintf("plain=%v", plain), func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_CONFIG_HOME", t.TempDir())
			t.Setenv("XDG_CACHE_HOME", t.TempDir())
			t.Setenv("XDG_STATE_HOME", t.TempDir())
			// Use production WAL mode for the child reading this database.
			database := db.SetupTestDBWithOpen(t)
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo watch", "watch regression", "")
			if err != nil {
				t.Fatal(err)
			}
			args := fmt.Sprintf("wj%d", jobID)
			if plain {
				args += " --plain"
			}
			t.Setenv("WEFT_WATCH_TEST_DB", db.Path())
			t.Setenv("WEFT_WATCH_TEST_ARGS", args)
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			// Allow the watch loop's 60-second polling backstop on systems
			// where file notifications do not report this test DB's writes.
			ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
			defer cancel()
			child := exec.CommandContext(ctx, executable, "-test.run=^TestWatchJobIDsWaitForTerminal$")
			var stderr bytes.Buffer
			child.Stderr = &stderr
			stdout, err := child.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := child.Start(); err != nil {
				t.Fatal(err)
			}
			queued := make(chan struct{}, 1)
			scanned := make(chan error, 1)
			go func() {
				scanner := bufio.NewScanner(stdout)
				for scanner.Scan() {
					if strings.Contains(strings.ToLower(scanner.Text()), "queued") {
						select {
						case queued <- struct{}{}:
						default:
						}
					}
				}
				scanned <- scanner.Err()
			}()
			done := make(chan error, 1)
			go func() {
				scanErr := <-scanned
				waitErr := child.Wait()
				if scanErr != nil {
					done <- scanErr
				} else {
					done <- waitErr
				}
			}()
			waited := false
			t.Cleanup(func() {
				cancel()
				if !waited {
					<-done
				}
			})
			select {
			case <-queued:
			case err := <-done:
				waited = true
				t.Fatalf("watch exited before observing queued job: %v; %s", err, &stderr)
			case <-ctx.Done():
				t.Fatal("watch did not print queued state")
			}
			select {
			case err := <-done:
				waited = true
				t.Fatalf("watch exited with job still queued: %v; %s", err, &stderr)
			case <-time.After(100 * time.Millisecond):
			}
			// An unplaced job has no attempt to close. Cancel its queued intent.
			if err := db.SetRequestedStatus(database, jobID, db.StatusCanceled); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				waited = true
				if err != nil {
					t.Fatalf("watch after completion: %v; %s", err, &stderr)
				}
			case <-ctx.Done():
				t.Fatal("watch did not exit after completion")
			}
		})
	}
}
