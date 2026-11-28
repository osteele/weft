package cmd

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// runDraftWithDuplicateRunRisk submits a draft through runRun with an
// optional --duplicate-run-risk flag and returns the recorded jobs.
func runDraftWithDuplicateRunRisk(t *testing.T, dir, command string, flag *string) ([]*db.Job, error) {
	t.Helper()
	resetRunGlobals(t)
	resetRunGPUMemMax(t)
	runDuplicateRunRisk = ""
	t.Cleanup(func() { runDuplicateRunRisk = "" })
	runDraft = true
	runDir = dir

	cmd := newRunTestCommand()
	cmd.Flags().StringVar(&runDuplicateRunRisk, "duplicate-run-risk", "", "")
	if flag != nil {
		if err := cmd.Flags().Set("duplicate-run-risk", *flag); err != nil {
			t.Fatalf("set --duplicate-run-risk: %v", err)
		}
	}
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	runErr := runRun(cmd, []string{command})

	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobs, err := db.ListJobsWithMaxAge(readDB, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	return jobs, runErr
}

func requireJobDuplicateRunRisk(t *testing.T, jobs []*db.Job, want db.JobDuplicateRunRisk) {
	t.Helper()
	if len(jobs) != 1 {
		t.Fatalf("jobs = %d, want 1", len(jobs))
	}
	value, set, valid := jobs[0].DuplicateRunRiskOverride()
	if want == "" {
		if set {
			t.Fatalf("job carries duplicate-run-risk %q, want none (global setting applies)", value)
		}
		return
	}
	if !set || !valid || value != want {
		t.Fatalf("job duplicate-run-risk = %q (set %t, valid %t), want %q", value, set, valid, want)
	}
}

func duplicateRunRiskScript(value string) string {
	return "# /// script\n# [tool.weft]\n# gpu = \"cpu\"\n# duplicate-run-risk = \"" + value + "\"\n# ///\nimport torch\n"
}

func strPtr(s string) *string { return &s }

func TestRunDuplicateRunRiskFlagIsStoredOnTheJob(t *testing.T) {
	for _, tc := range []struct {
		flag string
		want db.JobDuplicateRunRisk
	}{
		{flag: "accept", want: db.JobDuplicateRunRiskAccept},
		{flag: "avoid", want: db.JobDuplicateRunRiskAvoid},
		{flag: "AVOID", want: db.JobDuplicateRunRiskAvoid},
	} {
		t.Run(tc.flag, func(t *testing.T) {
			database := db.SetupTestDB(t)
			database.Close()
			jobs, err := runDraftWithDuplicateRunRisk(t, t.TempDir(), "echo ready", strPtr(tc.flag))
			if err != nil {
				t.Fatalf("runRun --duplicate-run-risk %s: %v", tc.flag, err)
			}
			requireJobDuplicateRunRisk(t, jobs, tc.want)
		})
	}
}

func TestRunWithoutDuplicateRunRiskLeavesTheGlobalSettingInCharge(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	jobs, err := runDraftWithDuplicateRunRisk(t, t.TempDir(), "echo ready", nil)
	if err != nil {
		t.Fatalf("runRun: %v", err)
	}
	requireJobDuplicateRunRisk(t, jobs, "")
}

func TestRunRejectsAnInvalidDuplicateRunRiskFlag(t *testing.T) {
	for _, value := range []string{"sometimes", "", "global"} {
		t.Run(value, func(t *testing.T) {
			database := db.SetupTestDB(t)
			database.Close()
			jobs, err := runDraftWithDuplicateRunRisk(t, t.TempDir(), "echo ready", strPtr(value))
			if err == nil {
				t.Fatalf("runRun accepted --duplicate-run-risk %q", value)
			}
			msg := err.Error()
			if !strings.Contains(msg, "--duplicate-run-risk") || !strings.Contains(msg, `"accept"`) || !strings.Contains(msg, `"avoid"`) {
				t.Fatalf("error %q does not name the flag and its accepted values", msg)
			}
			if len(jobs) != 0 {
				t.Fatalf("a rejected submission recorded %d job(s)", len(jobs))
			}
		})
	}
}

func TestRunAppliesPEP723DuplicateRunRisk(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeCUDATorchProject(t, duplicateRunRiskScript("avoid"))
	jobs, err := runDraftWithDuplicateRunRisk(t, dir, "python train.py", nil)
	if err != nil {
		t.Fatalf("runRun with [tool.weft] duplicate-run-risk: %v", err)
	}
	requireJobDuplicateRunRisk(t, jobs, db.JobDuplicateRunRiskAvoid)
}

func TestRunDuplicateRunRiskFlagBeatsPEP723(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeCUDATorchProject(t, duplicateRunRiskScript("avoid"))
	jobs, err := runDraftWithDuplicateRunRisk(t, dir, "python train.py", strPtr("accept"))
	if err != nil {
		t.Fatalf("runRun: %v", err)
	}
	requireJobDuplicateRunRisk(t, jobs, db.JobDuplicateRunRiskAccept)
}

func TestRunRejectsAnInvalidPEP723DuplicateRunRisk(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeCUDATorchProject(t, duplicateRunRiskScript("sometimes"))
	jobs, err := runDraftWithDuplicateRunRisk(t, dir, "python train.py", nil)
	if err == nil {
		t.Fatal("runRun accepted [tool.weft] duplicate-run-risk = \"sometimes\"")
	}
	if !strings.Contains(err.Error(), "duplicate-run-risk") || !strings.Contains(err.Error(), "sometimes") {
		t.Fatalf("error %q does not name the key and the rejected value", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("a rejected submission recorded %d job(s)", len(jobs))
	}
	// An explicit flag does not rescue a script whose metadata is invalid.
	if _, err := runDraftWithDuplicateRunRisk(t, dir, "python train.py", strPtr("accept")); err == nil {
		t.Fatal("runRun accepted an invalid script value because a flag was given")
	}
}

// queueJob (weft queue add, plans, dependent runs) applies the script key the
// same way and refuses an invalid explicit value.
func TestQueueJobAppliesAndValidatesDuplicateRunRisk(t *testing.T) {
	writeScript := func(t *testing.T, body string) string {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	script := "# /// script\n# [tool.weft]\n# duplicate-run-risk = \"avoid\"\n# ///\nprint(\"train\")\n"

	t.Run("script value", func(t *testing.T) {
		database := db.SetupTestDB(t)
		result, err := queueJob(database, queueJobOptions{WorkingDir: writeScript(t, script), Command: "uv run train.py"})
		if err != nil {
			t.Fatal(err)
		}
		job, err := db.GetJobByID(database, result.JobID)
		if err != nil {
			t.Fatal(err)
		}
		requireJobDuplicateRunRisk(t, []*db.Job{job}, db.JobDuplicateRunRiskAvoid)
	})
	t.Run("explicit value wins", func(t *testing.T) {
		database := db.SetupTestDB(t)
		result, err := queueJob(database, queueJobOptions{WorkingDir: writeScript(t, script), Command: "uv run train.py", DuplicateRunRisk: db.JobDuplicateRunRiskAccept})
		if err != nil {
			t.Fatal(err)
		}
		job, err := db.GetJobByID(database, result.JobID)
		if err != nil {
			t.Fatal(err)
		}
		requireJobDuplicateRunRisk(t, []*db.Job{job}, db.JobDuplicateRunRiskAccept)
	})
	t.Run("invalid explicit value", func(t *testing.T) {
		database := db.SetupTestDB(t)
		if _, err := queueJob(database, queueJobOptions{WorkingDir: t.TempDir(), Command: "echo hi", DuplicateRunRisk: "sometimes"}); err == nil {
			t.Fatal("queueJob accepted duplicate-run-risk \"sometimes\"")
		}
	})
	t.Run("invalid script value", func(t *testing.T) {
		database := db.SetupTestDB(t)
		bad := strings.Replace(script, `"avoid"`, `"sometimes"`, 1)
		if _, err := queueJob(database, queueJobOptions{WorkingDir: writeScript(t, bad), Command: "uv run train.py"}); err == nil {
			t.Fatal("queueJob accepted a script duplicate-run-risk of \"sometimes\"")
		}
	})
}

func TestJobDuplicateRunRiskInfoLine(t *testing.T) {
	for _, tc := range []struct {
		name string
		job  *db.Job
		want string // substring; "" means no line
	}{
		{name: "no override", job: &db.Job{Metadata: &db.JobMetadata{}}},
		{name: "avoid", job: &db.Job{Metadata: &db.JobMetadata{DuplicateRunRisk: "avoid"}}, want: "avoid (set on this job; overrides [autopilot] duplicate_run_risk)"},
		{name: "accept", job: &db.Job{Metadata: &db.JobMetadata{DuplicateRunRisk: "accept"}}, want: "accept (set on this job; overrides [autopilot] duplicate_run_risk)"},
		{name: "invalid", job: &db.Job{Metadata: &db.JobMetadata{DuplicateRunRisk: "sometimes"}}, want: `avoid (stored job value "sometimes" is not accept or avoid`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := jobDuplicateRunRiskInfoLine(tc.job)
			if tc.want == "" {
				if got != "" {
					t.Fatalf("info line = %q, want none for a job without its own policy", got)
				}
				return
			}
			if !strings.Contains(got, tc.want) {
				t.Fatalf("info line = %q, want it to contain %q", got, tc.want)
			}
		})
	}
}
