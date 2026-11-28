package cmd

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/ssh"
)

func TestReplanInventoryPreservesPlacementRestrictions(t *testing.T) {
	for _, tags := range [][]string{{"EXP-fixture"}, {db.TagInventory, "EXP-fixture"}, {db.TagRental, "EXP-fixture"}} {
		t.Run(strings.Join(tags, "+"), func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
				Host: "host-alpha", WorkingDir: "/tmp/replan-policy", Command: "printf fixture", Tags: tags,
				Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Hash: strings.Repeat("a", 64)}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			before, err := db.GetJobByID(database, jobID)
			if err != nil || before.LatestRunID == nil {
				t.Fatalf("missing private original attempt: %+v %v", before, err)
			}
			attempts := countJobAttempts(t, database, jobID)
			t.Cleanup(ssh.SetRunner(func(host, command string) (string, string, error) {
				return "", "ssh: connect to host " + host + " port 22: Connection timed out", fmt.Errorf("exit status 255")
			}))
			if err := replanOneJob(database, jobID); err != nil {
				t.Fatal(err)
			}
			after, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(after.Tags, before.Tags) {
				t.Fatalf("manual replan changed placement restrictions: before=%v after=%v", before.Tags, after.Tags)
			}
			if after.Host != "" || after.EffectiveStatus() != db.StatusQueued || after.LatestRunID == nil || *after.LatestRunID != *before.LatestRunID || countJobAttempts(t, database, jobID) != attempts {
				t.Fatalf("manual replan changed logical execution identity instead of placement: %+v", after)
			}
			if after.Command != before.Command || after.Metadata.Source.Pin.Hash != before.Metadata.Source.Pin.Hash {
				t.Fatal("manual replan changed the frozen command or source")
			}
		})
	}
}
