package ops

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
)

func writeCu128Project(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	dataloc.WriteTestTorchPin(t, dir, "2.9.1", "cu128")
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\nname = \"inspected\"\nversion = \"0.0.0\"\ndependencies = [\"torch==2.9.1\"]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestRefreshProjectDerivedMetadataScriptCapUncertainty(t *testing.T) {
	for _, tc := range []struct {
		name, replacement, want     string
		remove, wantErr, redirected bool
	}{
		{"missing", "", "9.0", true, true, false},
		{"malformed", "# /// script\n# [tool.weft\n# ///\n", "9.0", false, true, false},
		{"incomplete", "# /// script\n# [tool.weft]\n", "9.0", false, true, false},
		{"unbounded", "print('ok')\n", "", false, false, false},
		{"any", "# /// script\n# [tool.weft]\n# gpu-arch-max = \"any\"\n# ///\n", "any", false, false, false},
		{"missing-redirected", "", "9.0", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			var dir string
			if tc.redirected {
				dir = writeCu128Project(t)
			} else {
				dir = t.TempDir()
			}
			path := filepath.Join(dir, "bounded.py")
			if err := os.WriteFile(path, []byte("# /// script\n# [tool.weft]\n# gpu-arch-max = \"9.0\"\n# ///\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			id, err := db.RecordQueued(database, "", dir, "python bounded.py", "test")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobSetupPolicy(database, id, "none"); err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobMaxComputeCap(database, id, "9.0"); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if tc.redirected {
				job.EnvVars = []string{"PATH=/project/bin"}
			}
			if tc.remove {
				err = os.Remove(path)
			} else {
				err = os.WriteFile(path, []byte(tc.replacement), 0o644)
			}
			if err != nil {
				t.Fatal(err)
			}
			err = RefreshProjectDerivedMetadata(database, job)
			if (err != nil) != tc.wantErr {
				t.Fatalf("refresh error = %v, want error %v", err, tc.wantErr)
			}
			stored, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if job.MaxComputeCap != tc.want || stored.MaxComputeCap != tc.want {
				t.Fatalf("job cap %q stored cap %q, want %q", job.MaxComputeCap, stored.MaxComputeCap, tc.want)
			}
		})
	}
}

func TestRefreshProjectDerivedMetadata_SetupNoneKeepsOwnEnvOnly(t *testing.T) {
	for _, tc := range []struct {
		name        string
		setupPolicy string
		gpuClass    string
		wantCap     string
	}{
		{"owned CPU worker", "none", "", ""},
		{"owned GPU worker", "none", "nvidia", ""},
		{"automatic CPU worker", "", "", "12.0"},
		{"automatic GPU worker", "", "nvidia", "12.0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			dir := writeCu128Project(t)
			id, err := db.RecordQueuedWithGPU(database, "", dir, "review-worker --serve", "test", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobGPUClass(database, id, tc.gpuClass); err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobSetupPolicy(database, id, tc.setupPolicy); err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobMaxComputeCap(database, id, "9.0"); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if err := RefreshProjectDerivedMetadata(database, job); err != nil {
				t.Fatal(err)
			}
			stored, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if stored.MaxComputeCap != tc.wantCap || job.MaxComputeCap != tc.wantCap {
				t.Fatalf("refreshed cap: database=%q job=%q, want %q", stored.MaxComputeCap, job.MaxComputeCap, tc.wantCap)
			}
		})
	}
}

func TestProjectMetadataRefreshRetainsRedirectedProjectCap(t *testing.T) {
	dir := writeCu128Project(t)
	if err := os.WriteFile(filepath.Join(dir, "plain.py"), []byte("print('ok')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "env.py"), []byte("# /// script\n# dependencies = []\n# [tool.weft.env]\n# VIRTUAL_ENV = '/project'\n# ///\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		command string
		env     []string
		want    string
	}{
		{"python plain.py", nil, ""},
		{"python plain.py", []string{"PATH=/project/bin"}, "12.0"},
		{"python env.py", nil, "12.0"},
	} {
		job := &db.Job{WorkingDir: dir, Command: tc.command, GPUClass: "b200", SetupPolicy: "none", EnvVars: tc.env}
		derived, err := ComputeProjectDerivedMetadata(job)
		if err != nil {
			t.Fatal(err)
		}
		if got := derived.MaxComputeCap; got != tc.want {
			t.Errorf("%s: cap = %q, want %q", tc.command, got, tc.want)
		}
	}
}

// writeScriptInputsProject writes a real project directory: a .weft.toml with
// a project-level input plus a PEP 723 script declaring its own input.
func writeScriptInputsProject(t *testing.T, scriptInput string) string {
	t.Helper()
	dir := t.TempDir()
	script := "# /// script\n#\n# [tool.weft]\n# inputs = [\"" + scriptInput + "\"]\n# ///\nprint(\"train\")\n"
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".weft.toml"), []byte("inputs = [\"hf:weft-tests/project-dataset\"]\n"), 0o644); err != nil {
		t.Fatalf("write project config: %v", err)
	}
	return dir
}

// A submission that passed --input replaced the script's PEP 723 inputs, so a
// metadata refresh must keep the recorded project+CLI inputs and must not
// resurrect the replaced script declaration.
func TestRefreshProjectDerivedMetadataHonorsCLIInputReplacement(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := writeScriptInputsProject(t, "hf:weft-tests/large-script-model")
	jobID, err := db.RecordQueued(database, "test-host", dir, "python train.py", "cli replacement")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobInputs(database, jobID, []string{"hf:weft-tests/project-dataset", "hf:weft-tests/small-input"}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{InputsReplacedByCLI: true}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}

	if err := RefreshProjectDerivedMetadata(database, job); err != nil {
		t.Fatal(err)
	}

	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"hf:weft-tests/project-dataset", "hf:weft-tests/small-input"}
	if !reflect.DeepEqual(updated.Inputs, want) {
		t.Fatalf("refreshed inputs = %v, want %v (replaced script input must stay excluded)", updated.Inputs, want)
	}
	if !updated.ScriptInputsReplacedByCLI() {
		t.Fatalf("refresh dropped the CLI input replacement marker: %+v", updated.Metadata)
	}
}

// Jobs recorded without a replacement marker keep the historical merged
// semantics: a refresh still picks up current script input declarations.
func TestRefreshProjectDerivedMetadataWithoutReplacementTracksScriptInputs(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := writeScriptInputsProject(t, "hf:weft-tests/large-script-model")
	jobID, err := db.RecordQueued(database, "test-host", dir, "python train.py", "script derived")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobInputs(database, jobID, []string{"hf:weft-tests/project-dataset", "hf:weft-tests/large-script-model"}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}

	if err := RefreshProjectDerivedMetadata(database, job); err != nil {
		t.Fatal(err)
	}

	// The script's PEP 723 block changes after submission; the refresh picks
	// the new declaration up.
	script := "# /// script\n#\n# [tool.weft]\n# inputs = [\"hf:weft-tests/replacement-script-model\"]\n# ///\nprint(\"train\")\n"
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("rewrite script: %v", err)
	}
	if err := RefreshProjectDerivedMetadata(database, job); err != nil {
		t.Fatal(err)
	}

	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, input := range updated.Inputs {
		if input == "hf:weft-tests/replacement-script-model" {
			found = true
		}
	}
	if !found {
		t.Fatalf("refreshed inputs = %v, want the changed script input picked up", updated.Inputs)
	}
	if updated.ScriptInputsReplacedByCLI() {
		t.Fatalf("refresh invented a CLI input replacement marker: %+v", updated.Metadata)
	}
}

// The shared ops requeue path refreshes metadata before requeueing; a job
// whose submission replaced the script inputs keeps them excluded and gets a
// fresh queued attempt under the same job ID.
func TestRequeueJobPreservesCLIInputReplacement(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := writeScriptInputsProject(t, "hf:weft-tests/large-script-model")
	jobID, err := db.RecordQueued(database, "test-host", dir, "python train.py", "requeue replacement")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobInputs(database, jobID, []string{"hf:weft-tests/project-dataset", "hf:weft-tests/small-input"}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{InputsReplacedByCLI: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, end_time = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusFailed, time.Now().Unix(), jobID); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}

	result, err := RequeueJob(database, job, ExecuteOptions{})
	if err != nil {
		t.Fatalf("RequeueJob: %v", err)
	}
	if !result.Success {
		t.Fatalf("RequeueJob result = %+v, want success", result)
	}

	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.ID != jobID {
		t.Fatalf("requeued job ID = %d, want same job %d", updated.ID, jobID)
	}
	if updated.Status != db.StatusQueued {
		t.Fatalf("requeued status = %q, want queued", updated.Status)
	}
	want := []string{"hf:weft-tests/project-dataset", "hf:weft-tests/small-input"}
	if !reflect.DeepEqual(updated.Inputs, want) {
		t.Fatalf("requeued inputs = %v, want %v", updated.Inputs, want)
	}
	if !updated.ScriptInputsReplacedByCLI() {
		t.Fatalf("requeue dropped the CLI input replacement marker: %+v", updated.Metadata)
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts < 2 {
		t.Fatalf("attempts = %d, want a fresh attempt after the requeue", attempts)
	}
}

func TestRefreshRedirectedScriptPersistsJointTorchBounds(t *testing.T) {
	for _, policy := range []string{"auto", "none"} {
		for _, tc := range []struct {
			name, declaration, want string
			env                     []string
		}{
			{"isolated", "", "12.0", nil},
			{"external imports", "", "9.0", []string{"PYTHONPATH=/project"}},
			{"script imports", "# [tool.weft.env]\n# PYTHONPATH = '/project'\n", "9.0", nil},
			{"explicit unbounded", "# [tool.weft]\n# gpu-arch-max = 'any'\n", "any", []string{"PATH=/project/bin"}},
			{"explicit ceiling", "# [tool.weft]\n# gpu-arch-max = '12.0'\n", "12.0", []string{"PATH=/project/bin"}},
		} {
			t.Run(policy+"/"+tc.name, func(t *testing.T) {
				database := db.SetupTestDB(t)
				dir := t.TempDir()
				dataloc.WriteTestTorchPin(t, dir, "2.6.0", "cu124")
				if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\ndependencies = ['torch==2.6.0']\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				script := "# /// script\n# dependencies = ['torch==2.9.1']\n" + tc.declaration + "# ///\n"
				if err := os.WriteFile(filepath.Join(dir, "worker.py"), []byte(script), 0o644); err != nil {
					t.Fatal(err)
				}
				id, err := db.RecordQueuedWithGPU(database, "", dir, "uv run worker.py", "redirected script", "b200")
				if err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobSetupPolicy(database, id, policy); err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobEnvVars(database, id, tc.env); err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobMaxComputeCap(database, id, "12.0"); err != nil {
					t.Fatal(err)
				}
				job, err := db.GetJobByID(database, id)
				if err != nil {
					t.Fatal(err)
				}
				if err := RefreshProjectDerivedMetadata(database, job); err != nil {
					t.Fatal(err)
				}
				stored, err := db.GetJobByID(database, id)
				if err != nil {
					t.Fatal(err)
				}
				if stored.MaxComputeCap != tc.want {
					t.Fatalf("persisted architecture ceiling = %q, want %q", stored.MaxComputeCap, tc.want)
				}
			})
		}
	}
}
