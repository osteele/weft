package cmd

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placementintent"
)

func TestRunEditAttachesPoolAuthorityWithoutResyncOrNewAttempt(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "original pool")
	if err != nil {
		t.Fatal(err)
	}
	capCents := 17
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{Host: "host-alpha", MaxSpendCents: &capCents}); err != nil {
		t.Fatal(err)
	}
	before, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	intent := &placementintent.Intent{
		SchemaVersion: placementintent.Schema, Mode: "pool", Consumer: "agent-offload",
		Candidates: []string{"host-alpha", "host-beta"}, CommandSHA256: placementintent.CommandDigest(before.Command),
		SDKRequest: placementintent.Request{
			SchemaVersion:  placementintent.RequestSchema,
			Binding:        placementintent.Binding{JobID: ids.FormatJobID(jobID), IdempotencyKey: "original-task", ContextSHA256: strings.Repeat("a", 64)},
			Candidate:      placementintent.Candidate{Host: "host-alpha"},
			Worker:         json.RawMessage(`{"status_executable":"agent-offload-worker","run_executable":"agent-offload-task-worker","bin_dir":null,"bundle_id":null,"execution_source_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","protocol_version":2}`),
			Subject:        json.RawMessage(`{"harness":"omp","surface":"offload-task","selector":"original-selector","tool_policy":"workspace-write-no-shell","profile":null,"transport":"weft"}`),
			Requester:      json.RawMessage(`{"host":"original-requester","user":"operator"}`),
			Limits:         json.RawMessage(`{"max_cost_usd":0,"max_wall_seconds":3600}`),
			ConsumerPolicy: json.RawMessage(`{"role":"coding","original_server_policy_request":null,"original_server_policy_decision":null}`),
		},
		ConsumerContext: json.RawMessage(`{"schema_version":"agent-offload.placement-context/v1","original":"retained-context"}`),
	}
	data, err := json.Marshal(intent)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "original-intent.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	oldCheck := checkQueuedEditAttempt
	checkQueuedEditAttempt = func(job *db.Job, _ time.Duration) error {
		if job.ID != before.ID || job.Host != before.Host || job.LatestRunID == nil || before.LatestRunID == nil || *job.LatestRunID != *before.LatestRunID {
			return errors.New("queued source observation lost the original physical binding")
		}
		return nil
	}
	t.Cleanup(func() { checkQueuedEditAttempt = oldCheck })
	oldSync := editSyncSourcesFunc
	editSyncSourcesFunc = func(*sql.DB, string, string, string, []string, []string, int64) error {
		t.Error("logical pool authority attachment attempted to replace source bytes")
		return errors.New("source sync forbidden for authority-only edit")
	}
	t.Cleanup(func() { editSyncSourcesFunc = oldSync })
	oldHostSync := editSyncHostAfterQueueChangeFunc
	editSyncHostAfterQueueChangeFunc = func(*sql.DB, string) error {
		t.Error("authority-only edit attempted unrelated queue dispatch")
		return errors.New("host sync forbidden for authority-only edit")
	}
	t.Cleanup(func() { editSyncHostAfterQueueChangeFunc = oldHostSync })
	resetEditState()
	t.Cleanup(resetEditState)
	t.Cleanup(func() { editHostPlacementIntentFile = "" })
	command := newEditTestCommand()
	if err := command.Flags().Set("host-placement-intent", path); err != nil {
		t.Fatal(err)
	}
	var editErr error
	captureStdout(t, func() { editErr = runEdit(command, []string{fmt.Sprint(jobID)}) })
	if editErr != nil {
		t.Fatal(editErr)
	}
	after, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Command != before.Command || after.Host != before.Host || after.LatestRunID == nil || *after.LatestRunID != *before.LatestRunID || after.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("authority-only edit changed execution: before=%+v after=%+v", before, after)
	}
	overrides := after.CLIResourceOverrides
	if overrides == nil || overrides.HostPlacementIntent == nil || overrides.Host != "" || overrides.MaxSpendCents == nil || *overrides.MaxSpendCents != capCents {
		t.Fatalf("original pool or budget not retained: %+v", overrides)
	}
	if overrides.HostPlacementIntent.SDKRequest.Binding.JobID != ids.FormatJobID(jobID) {
		t.Fatal("CLI attachment did not preserve the original logical binding")
	}
}
