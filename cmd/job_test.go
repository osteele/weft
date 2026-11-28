package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func TestRecordedStagingDuration(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	logPath := filepath.Join(home, ".cache", "weft", "operations.log")
	if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil {
		t.Fatal(err)
	}
	entry := `{"op":"job.inputs_staged","job":42,"dur_ms":37000,"detail":"run_id=1 staged_for=37s"}` + "\n"
	if err := os.WriteFile(logPath, []byte(entry), 0o600); err != nil {
		t.Fatal(err)
	}
	got, ok := recordedStagingDuration(42)
	if !ok || got != 37*time.Second {
		t.Fatalf("recordedStagingDuration() = (%s, %v), want (37s, true)", got, ok)
	}
	if _, ok := recordedStagingDuration(43); ok {
		t.Fatal("duration reported for a job without a staging operation")
	}
}

// The hint must stay silent unless weft can actually show the declared floor
// was met. An absent observation is not evidence either way, and a wrong hint
// is worse than none — the whole defect being fixed is a misleading adjacency.
func TestDriverFloorSatisfiedHint_SilentWithoutEvidence(t *testing.T) {
	database := db.SetupTestDB(t)
	mkJob := func(reason string) *db.Job {
		return &db.Job{
			FailureReason: reason,
			GPUClass:      "nvidia",
			CLIResourceOverrides: &db.CLIResourceOverrides{
				MinCUDAVersion: "12.4",
			},
		}
	}
	for name, job := range map[string]*db.Job{
		"nil job":            nil,
		"no launch observed": mkJob(db.FailureReasonCUDADriverTooOld),
		"unrelated failure":  mkJob("some_other_reason"),
	} {
		t.Run(name, func(t *testing.T) {
			if hint := driverFloorSatisfiedHint(database, job); hint != "" {
				t.Errorf("hint emitted without evidence: %q", hint)
			}
		})
	}
}

// The hint fires when the machine's observed driver met the declared floor:
// that is exactly the case where the adjacent "Driver floor" line misleads.
func TestDriverFloorSatisfiedHint_NamesTheResolvedRuntime(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:        db.LaunchStatusFailed,
		DriverVersion: "550.90.07",
		CUDAVersion:   12.8,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	job := &db.Job{
		FailureReason:        db.FailureReasonCUDADriverTooOld,
		GPUClass:             "nvidia",
		LaunchID:             &launchID,
		CLIResourceOverrides: &db.CLIResourceOverrides{MinCUDAVersion: "12.4"},
	}
	hint := driverFloorSatisfiedHint(database, job)
	if hint == "" {
		t.Fatal("no hint for a driver-too-old failure on a machine that met the floor")
	}
	for _, want := range []string{"550.90.07", "met this job's declared floor", "not the cause"} {
		if !strings.Contains(hint, want) {
			t.Errorf("hint missing %q:\n%s", want, hint)
		}
	}
	// An older machine genuinely below the floor must NOT get the hint — there
	// the declaration really is the story.
	if err := db.UpdateLaunchDriverVersion(database, launchID, "470.10.01"); err != nil {
		t.Fatalf("UpdateLaunchDriverVersion: %v", err)
	}
	if hint := driverFloorSatisfiedHint(database, job); hint != "" {
		t.Errorf("hint emitted for a machine below the floor: %q", hint)
	}
}
