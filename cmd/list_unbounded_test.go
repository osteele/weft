package cmd

import (
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

func TestJobListDefaultKeepsLiveJobsAndNewestHistory(t *testing.T) {
	for _, tc := range []struct {
		name     string
		args     []string
		wantRows int
		wantLive int
	}{
		{"default", nil, 112, 57},
		{"explicit cap", []string{"--limit", "50"}, 50, 0},
		{"running filter", []string{"--running"}, 55, 55},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restoreListFlags(t)
			stubEmptyQueueStatus(t)
			database := db.SetupTestDB(t)
			liveIDs := map[int64]bool{}
			for i := range 112 {
				id, err := db.RecordQueued(database, "host-alpha", "/tmp/listing", "echo job", "")
				if err != nil {
					t.Fatal(err)
				}
				state := db.StatusRunning
				if i == 55 {
					state = db.StatusQueued
				} else if i == 56 {
					state = db.StatusUnresolved
				} else if i > 56 {
					state = db.StatusCompleted
				}
				if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ?`, state, time.Now().Add(-2*time.Hour).Unix(), id); err != nil {
					t.Fatal(err)
				}
				if i > 56 {
					if _, err := database.Exec(`UPDATE job_attempts SET end_time = ?, exit_code = 0 WHERE job_id = ?`, time.Now().Add(-time.Hour).Unix(), id); err != nil {
						t.Fatal(err)
					}
				} else {
					liveIDs[id] = true
				}
			}
			if err := db.RecordHostSync(database, "host-alpha", time.Now()); err != nil {
				t.Fatal(err)
			}
			command := &cobra.Command{Use: "list"}
			addListQueryFlags(command)
			if err := command.ParseFlags(append([]string{"--format", "json"}, tc.args...)); err != nil {
				t.Fatal(err)
			}
			document := renderJobListJSONDocument(t, database)
			rows := document["jobs"].([]any)
			if len(rows) != tc.wantRows {
				t.Fatalf("got %d rows, want %d", len(rows), tc.wantRows)
			}
			liveCount := 0
			previous := int64(113)
			for _, raw := range rows {
				id := int64(raw.(map[string]any)["id"].(float64))
				if id >= previous {
					t.Fatalf("job wj%d follows wj%d; want descending IDs", id, previous)
				}
				previous = id
				if liveIDs[id] {
					liveCount++
				}
			}
			if liveCount != tc.wantLive {
				t.Fatalf("got %d live jobs, want %d", liveCount, tc.wantLive)
			}
			selection := requireJobListJSONSelection(t, document)
			if selection["order"] != string(jobListJSONOrderNewestFirst) {
				t.Fatalf("unexpected selection order: %v", selection)
			}
			for _, raw := range requireJobListJSONConstraints(t, selection) {
				constraint := raw.(map[string]any)
				if tc.name != "explicit cap" && constraint["kind"] == string(jobListJSONConstraintLimit) {
					t.Fatalf("uncapped listing reports a row limit: %v", constraint)
				}
			}
		})
	}
}

func TestJobListEdgeUsesPublishedRowBound(t *testing.T) {
	restoreListFlags(t)
	jobs := make([]*db.Job, 60)
	for i := range jobs {
		jobs[i] = &db.Job{ID: int64(60 - i), Status: db.StatusQueued, Command: fmt.Sprintf("echo %d", i)}
	}
	published := newJobListJSONSelection(jobListJSONOrderNewestFirst, nil)
	listLimit = 0
	got, _, err := filterJobListEdge(jobs, published)
	if err != nil || len(got) != 60 {
		t.Fatalf("uncapped edge selection: rows=%d error=%v", len(got), err)
	}
	listLimit = 50
	got, selection, err := filterJobListEdge(jobs, published)
	if err != nil || len(got) != 50 || got[0].ID != 60 || got[49].ID != 11 {
		t.Fatalf("explicit edge cap: rows=%d error=%v", len(got), err)
	}
	if len(selection.Constraints) != 1 || selection.Constraints[0].Hidden == nil || *selection.Constraints[0].Hidden != 10 {
		t.Fatalf("edge cap does not report ten omitted jobs: %+v", selection)
	}
	published = newJobListJSONSelection(jobListJSONOrderNewestFirst, []jobListJSONConstraint{newJobListJSONConstraint(jobListJSONConstraintLimit, 50, 10, true)})
	listLimit = 50
	_, selection, err = filterJobListEdge(jobs[:50], published)
	if err != nil || len(selection.Constraints) != 1 || selection.Constraints[0].Hidden == nil || *selection.Constraints[0].Hidden != 10 {
		t.Fatalf("equal-cap request lost the hub's omissions: %+v, %v", selection, err)
	}
	listLimit = 40
	_, selection, err = filterJobListEdge(jobs[:50], published)
	if err != nil || len(selection.Constraints) != 1 || selection.Constraints[0].Hidden == nil || *selection.Constraints[0].Hidden != 20 {
		t.Fatalf("smaller-cap request lost the hub's omissions: %+v, %v", selection, err)
	}
	listHost = "absent-host"
	_, selection, err = filterJobListEdge(jobs[:50], published)
	if err != nil || selection.Complete || len(selection.Constraints) != 1 || selection.Constraints[0].Hidden != nil {
		t.Fatalf("filtered capped snapshot invented completeness: %+v, %v", selection, err)
	}
	listHost = ""
	listLimit = 51
	if _, _, err := filterJobListEdge(jobs[:50], published); err == nil {
		t.Fatal("accepted an explicit cap beyond an older hub's published row bound")
	}
	listLimit = 0
	if _, _, err := filterJobListEdge(jobs[:50], published); err == nil {
		t.Fatal("accepted an uncapped request against an older hub's capped snapshot")
	}
}
