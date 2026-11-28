package cmd

import (
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/spf13/cobra"
)

func TestLifecycleLogScopesJobBeforeLimitAndStatistics(t *testing.T) {
	database := db.SetupTestDB(t)
	first, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "selected")
	if err != nil {
		t.Fatal(err)
	}
	other, err := db.RecordQueued(database, "host-beta", t.TempDir(), "true", "unrelated")
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range []*db.LifecycleEvent{
		{OccurredAt: 100, EventKind: "queue.fixture.old", JobID: first, Detail: "owned-old"},
		{OccurredAt: 200, EventKind: "queue.fixture.new", JobID: first, Detail: "owned-new"},
		{OccurredAt: 300, EventKind: "queue.fixture.foreign", JobID: other, Detail: "foreign-newest"},
	} {
		if err := db.InsertLifecycleEvent(database, event); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, mode string
	}{
		{"latest selected job event", "listing"},
		{"all selected job statistics", "stats"},
		{"zero requested lines", "zero"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetLogModeState()
			t.Cleanup(resetLogModeState)
			command := &cobra.Command{Use: "log", Args: validateLogArgs, RunE: runLog}
			addLogFlags(command)
			args := []string{"--events", "--job", ids.FormatJobID(first), "--lines", "1"}
			if tc.mode == "stats" {
				args = append(args, "--stats")
			} else if tc.mode == "zero" {
				args[len(args)-1] = "0"
			}
			command.SetArgs(args)
			output := captureStdout(t, func() {
				if err := command.Execute(); err != nil {
					t.Fatal(err)
				}
			})
			if strings.Contains(output, "foreign") {
				t.Fatalf("unrelated job leaked through --job: %s", output)
			}
			switch tc.mode {
			case "listing":
				if !strings.Contains(output, "owned-new") || strings.Contains(output, "owned-old") {
					t.Fatalf("job filter was not applied before the recent-event limit: %s", output)
				}
			case "stats":
				if !strings.Contains(output, "queue.fixture.old") || !strings.Contains(output, "queue.fixture.new") {
					t.Fatalf("statistics lost selected-job history: %s", output)
				}
			case "zero":
				if output != "" {
					t.Fatalf("zero-line request emitted events: %s", output)
				}
			}
		})
	}
}
