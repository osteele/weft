package narrate

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/jobview"
)

func TestJobViewActivityContract(t *testing.T) {
	pending := db.StatusQueued
	memGB := 80
	job := &db.Job{
		ID:                   42,
		Host:                 "cool30",
		WorkingDir:           "/work/augur",
		Command:              "python train.py --epochs 10",
		Description:          "training run",
		Project:              "augur",
		Status:               db.StatusRunning,
		PendingStatus:        &pending,
		StartTime:            1_000,
		QueuedAt:             900,
		GPU:                  "0,1",
		GPUClass:             "h100",
		GPUMemGB:             &memGB,
		Tags:                 []string{"benchmark"},
		GeneratedDescription: "ignored generated description",
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{
			Hash: "identity-hash",
			Pin:  &db.JobSourcePinMetadata{Hash: "pinned-hash"},
			Roots: []db.JobSourceRootMetadata{{
				LocalPath:     "/work/augur",
				MountBasename: "augur",
				Hash:          "root-hash",
				VCS: &db.JobSourceVCSMetadata{
					Type: "jj", Revision: "abc123", ChangeID: "change-id", Dirty: true,
				},
			}},
		}},
	}

	view := jobToView(nil, job, nil, jobview.PlacementStatus{
		Bucket:    jobview.BucketQueued,
		DisplayAt: 950,
	}, nil)
	if view.Status != db.StatusRunning || view.EffectiveStatus != db.StatusQueued {
		t.Fatalf("stored/effective status = %q/%q", view.Status, view.EffectiveStatus)
	}
	if view.StartTime != 1_000 || view.PlacementAt != 950 || view.StateSince != 950 {
		t.Fatalf("timing fields = start:%d placement:%d state:%d", view.StartTime, view.PlacementAt, view.StateSince)
	}
	if view.Description != "training run" || view.CommandFull != job.Command {
		t.Fatalf("description/command = %q/%q", view.Description, view.CommandFull)
	}
	if view.GPU != "0,1" || view.GPUClass != "h100" || view.GPUMemGB == nil || *view.GPUMemGB != 80 {
		t.Fatalf("GPU fields = %+v", view)
	}
	if view.Source == nil || view.Source.WorkingDir != "/work/augur" || view.Source.PinnedSnapshotHash != "pinned-hash" {
		t.Fatalf("source = %+v", view.Source)
	}
	if len(view.Source.Roots) != 1 || view.Source.Roots[0].VCS == nil || view.Source.Roots[0].VCS.ChangeID != "change-id" {
		t.Fatalf("source roots = %+v", view.Source.Roots)
	}

	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal view: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decode view fields: %v", err)
	}
	if _, exists := fields["duration"]; exists {
		t.Fatalf("activity contract must not publish a preformatted duration: %s", raw)
	}
	if _, exists := fields["placement_diagnosis"]; exists {
		t.Fatalf("activity contract must omit placement_diagnosis when unknown: %s", raw)
	}
}

func TestJobViewCarriesPlacementDiagnosis(t *testing.T) {
	diagnosis := blockreason.NewDiagnosis()
	diagnosis.Category = blockreason.CategoryNoOffers
	diagnosis.Search = blockreason.DiagnosisSearchFromOfferConstraints(
		cloud.OfferConstraints{GPUClass: "A100", MinGPUMemGB: 80}, "", 0, true)
	diagnosis.FilterStage = "survival"
	diagnosis.Survival = &blockreason.DiagnosisSurvival{
		Threshold:    0.4,
		BestRejected: 0.397,
	}
	blocked := &blockreason.Structured{
		Summary:   "no offers from providers for gpu=A100",
		Launch:    "no offers from providers for gpu=A100",
		Diagnosis: diagnosis,
	}

	withDiagnosis := &db.Job{
		ID:                   42,
		Status:               db.StatusQueued,
		GPUClass:             "A100",
		PlacementBlockedJSON: blocked.Marshal(),
	}
	view := jobToView(nil, withDiagnosis, nil, jobview.PlacementStatus{Bucket: jobview.BucketUnplaced}, nil)
	if view.PlacementDiagnosis == nil {
		t.Fatal("placement_diagnosis missing, want the structured diagnosis on the snapshot job")
	}
	if view.PlacementDiagnosis.Category != blockreason.CategoryNoOffers || view.PlacementDiagnosis.Schema != blockreason.DiagnosisSchema {
		t.Fatalf("placement_diagnosis = %+v, want schema %d no_offers", view.PlacementDiagnosis, blockreason.DiagnosisSchema)
	}
	if view.PlacementDiagnosis.Search == nil || view.PlacementDiagnosis.Search.GPUClass != "A100" {
		t.Fatalf("placement_diagnosis.search = %+v, want gpu_class A100", view.PlacementDiagnosis.Search)
	}
	if view.PlacementDiagnosis.Survival == nil ||
		view.PlacementDiagnosis.Survival.Threshold != 0.4 ||
		view.PlacementDiagnosis.Survival.BestRejected != 0.397 {
		t.Fatalf("placement_diagnosis.survival = %+v, want {0.4 0.397}", view.PlacementDiagnosis.Survival)
	}
	// The snapshot crosses a process boundary as JSON; the survival payload
	// must survive that encoding too.
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal view: %v", err)
	}
	var encoded struct {
		Diagnosis *blockreason.Diagnosis `json:"placement_diagnosis"`
	}
	if err := json.Unmarshal(raw, &encoded); err != nil {
		t.Fatalf("decode view: %v", err)
	}
	if encoded.Diagnosis == nil || encoded.Diagnosis.Survival == nil ||
		encoded.Diagnosis.Survival.Threshold != 0.4 || encoded.Diagnosis.Survival.BestRejected != 0.397 {
		t.Fatalf("placement_diagnosis.survival through snapshot JSON = %+v", encoded.Diagnosis)
	}

	// A job whose blocker predates the diagnosis carries none; the field is
	// omitted, not zeroed.
	plain := &db.Job{ID: 43, Status: db.StatusQueued, PlacementBlockedJSON: (&blockreason.Structured{Summary: "old block"}).Marshal()}
	view = jobToView(nil, plain, nil, jobview.PlacementStatus{Bucket: jobview.BucketUnplaced}, nil)
	if view.PlacementDiagnosis != nil {
		t.Fatalf("placement_diagnosis = %+v, want nil for a prose-only blocker", view.PlacementDiagnosis)
	}
	raw, err = json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal view: %v", err)
	}
	if strings.Contains(string(raw), "placement_diagnosis") {
		t.Fatalf("omitted diagnosis must not appear in the encoded job: %s", raw)
	}
}

func TestSnapshotJobSubmitterSession(t *testing.T) {
	database := db.SetupTestDB(t)
	withID, err := db.RecordQueued(database, "cool30", "/tmp/augur", "echo with", "with session")
	if err != nil {
		t.Fatal(err)
	}
	withoutID, err := db.RecordQueued(database, "cool30", "/tmp/augur", "echo without", "without session")
	if err != nil {
		t.Fatal(err)
	}
	const session = "opaque-agent-session-123"
	if err := db.SetJobSubmitterSession(database, withID, session); err != nil {
		t.Fatal(err)
	}

	snapshot, err := BuildSnapshot(database, SnapshotOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		id      int64
		want    string
		present bool
	}{
		{withID, session, true},
		{withoutID, "", false},
	} {
		view, ok := snapshot.Jobs[tt.id]
		if !ok || view.SubmitterSession != tt.want {
			t.Fatalf("job %d view = %+v, want submitter session %q", tt.id, view, tt.want)
		}
		raw, err := json.Marshal(view)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil {
			t.Fatal(err)
		}
		value, present := fields["submitter_session"]
		if present != tt.present || (present && string(value) != `"`+tt.want+`"`) {
			t.Fatalf("job %d JSON = %s, want submitter_session present = %t", tt.id, raw, tt.present)
		}
	}
}

func TestTerminalJobViewsSubmitterSession(t *testing.T) {
	database := db.SetupTestDB(t)
	const session = "opaque-agent-session-123"
	for _, tt := range []struct {
		name   string
		recent bool
	}{
		{"removed", false},
		{"recent", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			id, err := db.RecordQueued(database, "cool30", "/tmp/augur", "echo ok", tt.name)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobSubmitterSession(database, id, session); err != nil {
				t.Fatal(err)
			}
			if err := db.CloseAttempt(database, id, db.StatusCompleted, nil, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			var delta Delta
			if tt.recent {
				prev := &Snapshot{Time: time.Now().Add(-time.Minute), Jobs: map[int64]JobView{}}
				if err := delta.AddRecentTerminalJobs(database, prev, ""); err != nil {
					t.Fatal(err)
				}
			} else {
				delta.JobRemoved = []int64{id}
				if err := delta.ResolveRemovedJobs(database); err != nil {
					t.Fatal(err)
				}
			}
			found := false
			for _, view := range delta.JobFinished {
				if view.ID == id {
					found = true
					if view.SubmitterSession != session {
						t.Fatalf("terminal view = %+v, want session %q", view, session)
					}
				}
			}
			if !found {
				t.Fatalf("job %d missing from terminal views: %+v", id, delta.JobFinished)
			}
		})
	}
}

func TestJobChangedOnSubmitterSession(t *testing.T) {
	before := JobView{ID: 1, Status: db.StatusQueued}
	after := before
	after.SubmitterSession = "opaque-agent-session-123"
	if !jobChanged(before, after) {
		t.Fatal("submitter session change did not change job")
	}
	delta := DiffSnapshots(&Snapshot{Jobs: map[int64]JobView{1: before}}, &Snapshot{Jobs: map[int64]JobView{1: after}})
	if len(delta.JobChanged) != 1 || delta.JobChanged[0].After.SubmitterSession != after.SubmitterSession {
		t.Fatalf("job changed delta = %+v", delta.JobChanged)
	}
}

func TestInstanceViewPublishesAgentActivity(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
		LaunchID: launchID, InstancePhase: "post_job_uploads_drained:6399",
	}); err != nil {
		t.Fatal(err)
	}

	snapshot, err := BuildSnapshot(database, SnapshotOptions{})
	if err != nil {
		t.Fatal(err)
	}
	view, ok := snapshot.Instances[launchID]
	if !ok {
		t.Fatalf("snapshot omitted launch %d", launchID)
	}
	if view.Status != db.LaunchStatusRunning || view.ActivityStatus != "finalizing" || view.Phase != "post_job_uploads_drained:6399" {
		t.Fatalf("instance view = %+v", view)
	}

	before := &Snapshot{Jobs: map[int64]JobView{}, Instances: map[int64]InstanceView{
		launchID: {ID: launchID, Status: db.LaunchStatusRunning, ActivityStatus: db.LaunchStatusRunning},
	}}
	after := &Snapshot{Jobs: map[int64]JobView{}, Instances: map[int64]InstanceView{launchID: view}}
	delta := DiffSnapshots(before, after)
	if len(delta.InstChanged) != 1 {
		t.Fatalf("instance activity delta = %+v, want one change", delta.InstChanged)
	}
}

func TestJobStateSinceUsesOnlyMatchingSemanticTimestamp(t *testing.T) {
	end := int64(2_000)
	job := &db.Job{StartTime: 1_000, QueuedAt: 900, EndTime: &end}
	tests := []struct {
		name        string
		bucket      jobview.Bucket
		placementAt int64
		want        int64
	}{
		{name: "running uses execution start", bucket: jobview.BucketRunning, placementAt: 950, want: 1_000},
		{name: "placement uses placement timestamp", bucket: jobview.BucketLaunching, placementAt: 950, want: 950},
		{name: "queued falls back to queue epoch", bucket: jobview.BucketQueued, want: 900},
		{name: "terminal uses end", bucket: jobview.BucketCompletions, want: 2_000},
		{name: "paused remains unknown", bucket: jobview.BucketPaused, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := jobStateSince(job, tt.bucket, tt.placementAt); got != tt.want {
				t.Fatalf("jobStateSince = %d, want %d", got, tt.want)
			}
		})
	}
}

// The activity snapshot carries the project's short display name from the
// user config, so a display client never reads weft's config files. A
// project with no short name, or one equal to its real name, omits the key.
func TestSnapshotJobProjectDisplayName(t *testing.T) {
	database := db.SetupTestDB(t)
	path := config.ConfigPath()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("[project_short_names]\nllm-performance-models = \"augur\"\nsame = \"same\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })

	mk := func(project string) int64 {
		id, err := db.RecordQueued(database, "cool30", "/tmp/"+project, "echo hi", project)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`UPDATE jobs SET project = ? WHERE id = ?`, project, id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	long, same, plain := mk("llm-performance-models"), mk("same"), mk("plain")

	snapshot, err := BuildSnapshot(database, SnapshotOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		id   int64
		want string
	}{{long, "augur"}, {same, ""}, {plain, ""}} {
		view := snapshot.Jobs[tt.id]
		if view.ProjectDisplayName != tt.want {
			t.Fatalf("job %d project_display_name = %q, want %q", tt.id, view.ProjectDisplayName, tt.want)
		}
		raw, err := json.Marshal(view)
		if err != nil {
			t.Fatal(err)
		}
		if present := strings.Contains(string(raw), `"project_display_name"`); present != (tt.want != "") {
			t.Fatalf("job %d JSON = %s, want project_display_name present = %t", tt.id, raw, tt.want != "")
		}
	}

	// The unprocessed inbox views carry it too.
	const session = "display-name-session"
	if err := db.SetJobSubmitterSession(database, long, session); err != nil {
		t.Fatal(err)
	}
	exitZero := 0
	if err := db.CloseAttempt(database, long, db.StatusCompleted, &exitZero, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	views, err := LoadUnprocessedJobViews(database, "", session)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, view := range views.Jobs {
		if view.ID == long {
			found = true
			if view.ProjectDisplayName != "augur" {
				t.Fatalf("unprocessed view project_display_name = %q, want augur", view.ProjectDisplayName)
			}
		}
	}
	if !found {
		t.Fatalf("completed job %d missing from unprocessed views: %+v", long, views.Jobs)
	}
}
