package explain

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
)

// seedStartingJobWithPhase creates a launch plus one job in the starting
// state and publishes the phase built for the real job ID in the launch's
// live state, the way the sync loop would have cached an attributed agent
// phase. It returns the database, the job ID, and the phase as stored.
func seedStartingJobWithPhase(t *testing.T, launchStatus string, phaseFor func(jobID, runID int64) string) (*sql.DB, int64, string) {
	t.Helper()
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:  launchStatus,
		GPUSpec: "RTX PRO 4500",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python bench.py", "bench job")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := db.MarkQueuedJobStarting(database, jobID); err != nil {
		t.Fatalf("MarkQueuedJobStarting: %v", err)
	}
	current, err := db.GetJobByID(database, jobID)
	if err != nil || current.LatestRunID == nil {
		t.Fatalf("current attempt: %v (%+v)", err, current)
	}
	phase := phaseFor(jobID, *current.LatestRunID)
	if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
		LaunchID:      launchID,
		InstancePhase: phase,
	}); err != nil {
		t.Fatalf("UpsertLaunchLiveState: %v", err)
	}
	return database, jobID, phase
}

func gatePhase(jobID, runID int64, deadline time.Time, observation string) string {
	return fmt.Sprintf("setup:%d:%s", jobID,
		campaign.FormatPhaseGateWait(campaign.PhaseGateBenchmarkGPUIdle, runID, deadline, observation))
}

func TestForJobNamesBenchmarkIdleAdmissionGate(t *testing.T) {
	for _, state := range []string{db.StatusStarting, db.StatusRunning} {
		t.Run(state, func(t *testing.T) {
			now := time.Now()
			database, jobID, _ := seedStartingJobWithPhase(t, db.LaunchStatusRunning, func(jobID, runID int64) string {
				return gatePhase(jobID, runID, now.Add(4*time.Minute), "GPU 0 utilization=100%>5%")
			})
			if state == db.StatusRunning {
				if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
					t.Fatal(err)
				}
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.EffectiveStatus() != state {
				t.Fatalf("fixture status = %q, want %q", job.EffectiveStatus(), state)
			}
			x := ForJob(t.Context(), database, job, now)
			if !strings.Contains(x.PrimaryReason, "GPU 0 utilization=100%>5%") {
				t.Fatalf("current physical attempt's gate cause was hidden: %+v", x)
			}
			stored, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if stored.EffectiveStatus() != state || x.State != state {
				t.Fatalf("gate diagnosis reinterpreted execution status: stored=%q display=%q, want %q",
					stored.EffectiveStatus(), x.State, state)
			}
		})
	}
}

// Unowned, expired and cleared reports do not attribute GPU occupancy to the
// current physical attempt.
func TestForJobBenchmarkGateEvidenceNegativeControls(t *testing.T) {
	for _, tt := range []struct {
		name  string
		phase func(jobID, runID int64) string
	}{
		{"foreign job evidence", func(jobID, runID int64) string {
			return gatePhase(jobID+1, runID, time.Now().Add(4*time.Minute), "GPU 0 utilization=100%>5%")
		}},
		{"same job foreign physical run", func(jobID, runID int64) string {
			return gatePhase(jobID, runID+1, time.Now().Add(4*time.Minute), "GPU 0 utilization=100%>5%")
		}},
		{"unbound physical run", func(jobID, runID int64) string {
			return gatePhase(jobID, 0, time.Now().Add(4*time.Minute), "GPU 0 utilization=100%>5%")
		}},
		{"expired admission budget", func(jobID, runID int64) string {
			return gatePhase(jobID, runID, time.Now().Add(-time.Minute), "GPU 0 utilization=100%>5%")
		}},
		{"phase past setup", func(jobID, runID int64) string {
			return fmt.Sprintf("running:%d", jobID)
		}},
		{"plain setup without evidence", func(jobID, runID int64) string {
			return fmt.Sprintf("setup:%d", jobID)
		}},
		{"malformed detail", func(jobID, runID int64) string {
			return fmt.Sprintf("setup:%d:benchmark_gpu_idle|soon|busy", jobID)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			database, jobID, _ := seedStartingJobWithPhase(t, db.LaunchStatusRunning, tt.phase)

			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID: %v", err)
			}
			x := ForJob(t.Context(), database, job, time.Now())
			text := DiagnoseText(x)
			if strings.Contains(text, "GPU 0 utilization=100%>5%") || x.Confidence == "high" {
				t.Fatalf("%s: unowned or stale evidence became authoritative:\n%s", tt.name, text)
			}
		})
	}
}

// TestForJobBenchmarkGateEvidenceUnknownTelemetry pins the explicit unknown
// wording: unconfirmed telemetry must be named as such, never phrased as
// observed occupancy.
func TestForJobBenchmarkGateEvidenceUnknownTelemetry(t *testing.T) {
	now := time.Now()
	database, jobID, _ := seedStartingJobWithPhase(t, db.LaunchStatusRunning, func(jobID, runID int64) string {
		return gatePhase(jobID, runID, now.Add(2*time.Minute), "GPU idle status unknown (incomplete telemetry)")
	})

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	x := ForJob(t.Context(), database, job, now)
	text := DiagnoseText(x)
	if !strings.Contains(text, "GPU idle status unknown (incomplete telemetry)") {
		t.Fatalf("diagnosis lost the explicit unknown-telemetry wording:\n%s", text)
	}
	if strings.Contains(text, "utilization=100%") {
		t.Fatalf("unknown telemetry was presented as observed occupancy:\n%s", text)
	}
}

// TestForJobBenchmarkGateTerminalLaunchNotLive pins the launch-liveness
// guard: once the launch reached a terminal state, its cached gate evidence
// must not present as a live blocker even while the budget is unexpired.
func TestForJobBenchmarkGateTerminalLaunchNotLive(t *testing.T) {
	now := time.Now()
	database, jobID, _ := seedStartingJobWithPhase(t, db.LaunchStatusFailed, func(jobID, runID int64) string {
		return gatePhase(jobID, runID, now.Add(4*time.Minute), "GPU 0 utilization=100%>5%")
	})

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	x := ForJob(t.Context(), database, job, now)
	text := DiagnoseText(x)
	if strings.Contains(text, "GPU 0 utilization=100%>5%") || x.Confidence == "high" {
		t.Fatalf("terminal launch evidence presented as a live blocker (confidence %q):\n%s", x.Confidence, text)
	}
}
