package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
	"github.com/spf13/cobra"
)

// `weft run --attr KEY=VALUE` records opaque client attributes on the job;
// malformed --attr values are usage errors that create no job and name the
// offending argument.
// The --attr flag must stay registered on every submission and list surface;
// a displaced registration fails every invocation with unknown-flag.
func TestAttrFlagsAreRegistered(t *testing.T) {
	for _, cmd := range []*cobra.Command{runCmd, queueAddCmd, listCmd, jobListCmd, projectJobsCmd} {
		if flag := cmd.Flags().Lookup("attr"); flag == nil {
			t.Fatalf("command %q is missing the --attr flag", cmd.Name())
		}
	}
}

func TestRunRunRecordsAttributes(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	dir := t.TempDir()
	resetRunGlobals(t)
	origRecord := recordQueuedJobMutationFunc
	t.Cleanup(func() {
		recordQueuedJobMutationFunc = origRecord
		validateRentalJobImageFunc = campaign.ValidateJobImageAvailability
	})
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}
	runDir = dir
	runAttrs = []string{
		"submitter=agent-review",
		"review_procedure=approval.v2",
		"model=claude-opus-4.6",
		"subject=weft/11229",
	}
	validateRentalJobImageFunc = func(context.Context, *config.Config, string, string) error { return nil }

	cmd := newRunTestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("runRun: %v\noutput:\n%s", err, out.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs len = %d, want 1", len(jobs))
	}
	want := map[string]string{
		"submitter":        "agent-review",
		"review_procedure": "approval.v2",
		"model":            "claude-opus-4.6",
		"subject":          "weft/11229",
	}
	if jobs[0].Metadata == nil || !reflect.DeepEqual(jobs[0].Metadata.Attributes, want) {
		t.Fatalf("stored attributes = %+v, want %v", jobs[0].Metadata, want)
	}
}

func TestRunRunRejectsInvalidAttributesWithoutCreatingAJob(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()

	dir := t.TempDir()
	resetRunGlobals(t)
	origRecord := recordQueuedJobMutationFunc
	t.Cleanup(func() {
		recordQueuedJobMutationFunc = origRecord
		validateRentalJobImageFunc = campaign.ValidateJobImageAvailability
	})
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		t.Fatal("a submission with malformed --attr must not reach the recorder")
		return 0, nil
	}
	runDir = dir

	tests := []struct {
		name  string
		attrs []string
		want  string
	}{
		{"missing equals", []string{"submitter"}, "KEY=VALUE"},
		{"duplicate key", []string{"submitter=a", "submitter=b"}, "duplicate attribute key"},
		{"bad key", []string{"Submitter=agent"}, "must match"},
		{"empty value", []string{"submitter="}, "got an empty value"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runAttrs = tc.attrs
			cmd := newRunTestCommand()
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			err := runRun(cmd, []string{"python train.py"})
			if err == nil {
				t.Fatalf("runRun accepted %v", tc.attrs)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want containing %q", err, tc.want)
			}
			if !strings.Contains(err.Error(), "--attr") {
				t.Fatalf("error %q does not name the offending --attr argument", err)
			}
			readDB, err := db.Open()
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer readDB.Close()
			jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
			if err != nil {
				t.Fatalf("list jobs: %v", err)
			}
			if len(jobs) != 0 {
				t.Fatalf("jobs recorded = %d, want 0", len(jobs))
			}
		})
	}
}
