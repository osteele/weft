package campaign

import (
	"context"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestReconcileExpiredBootstrapUsesConfirmedProviderAbsence(t *testing.T) {
	for _, tc := range []struct {
		name        string
		instance    *cloud.Instance
		err         error
		wantDestroy bool
	}{
		{name: "explicit per-ID absence", err: cloud.ErrInstanceNotFound, wantDestroy: true},
		{name: "observed destroyed", instance: &cloud.Instance{ProviderID: "expired-bootstrap", Status: cloud.ProviderStatusDestroyed}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			old := time.Now().Add(-2 * time.Hour).Unix()
			id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090", CreatedAt: old})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetLaunchProviderID(database, id, "expired-bootstrap"); err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE launches SET created_at = ?, launched_at = ?, bootstrap_deadline_unix = ? WHERE id = ?`, old, old, old+600, id); err != nil {
				t.Fatal(err)
			}
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "test", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobLaunchID(database, jobID, id); err != nil {
				t.Fatal(err)
			}
			destroyed := false
			client := &cloud.MockClient{
				ProviderVal:          cloud.ProviderVastai,
				ListAllInstancesFunc: func() ([]cloud.Instance, error) { return nil, nil },
				ShowInstanceFunc:     func(string) (*cloud.Instance, error) { return tc.instance, tc.err },
				DestroyInstanceFunc: func(string) error {
					destroyed = true
					return nil
				},
			}
			if _, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil); err != nil {
				t.Fatal(err)
			}
			if destroyed != tc.wantDestroy {
				t.Fatalf("provider destroy = %v, want %v", destroyed, tc.wantDestroy)
			}
			launch, err := db.GetLaunch(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if launch.Status != db.LaunchStatusFailed {
				t.Fatalf("launch = %s; want terminal failed bootstrap", launch.Status)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.Status != db.StatusQueued || job.LaunchID != nil {
				t.Fatalf("job = status %s, launch %v; want queued and detached", job.Status, job.LaunchID)
			}
		})
	}
}
