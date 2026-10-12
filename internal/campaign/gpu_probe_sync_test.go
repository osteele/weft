package campaign

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

func TestSyncInstanceState_PersistsGPUObservation(t *testing.T) {
	for _, status := range []string{db.LaunchStatusRunning, db.LaunchStatusFailed} {
		t.Run(status, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			id, err := db.CreateLaunch(database, &db.Launch{
				Status: status, Provider: "vastai", DriverVersion: "580.1",
			})
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/test/"+r2keys.InstanceGPUProbe(id) {
					http.NotFound(w, req)
					return
				}
				fmt.Fprint(w, `{"status":"ok","driver_version":"570.133.07","cuda_driver_version":"12.8","gpus":[{"name":"RTX 4090","compute_capability":"8.9"}]}`)
			}))
			defer server.Close()
			client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test", AccessKeyID: "test", SecretAccessKey: "test"})
			if err != nil {
				t.Fatal(err)
			}
			launch, err := db.GetLaunch(database, id)
			if err != nil {
				t.Fatal(err)
			}
			SyncInstanceState(context.Background(), database, launch, nil, client, nil, JobState{}, SyncInstanceStateOpts{})
			stored, err := db.GetLaunch(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if stored.GPUProbe == nil || stored.GPUProbe.DriverVersion != "570.133.07" || stored.GPUProbe.CUDADriverVersion != "12.8" {
				t.Fatalf("observed versions were not retained: %+v", stored.GPUProbe)
			}
			if stored.DriverVersion != "580.1" {
				t.Fatalf("observation overwrote advertised driver: %q", stored.DriverVersion)
			}
		})
	}
}
