package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/runner"
)

func TestRentalSetupPolicyPreservesImageEnvironment(t *testing.T) {
	installStallableFakeRclone(t, "setup-policy-no-stall")
	for _, policy := range []string{"none", ""} {
		name := policy
		if name == "" {
			name = "automatic setup"
		}
		t.Run(name, func(t *testing.T) {
			workDir := t.TempDir()
			stackPath := filepath.Join(workDir, "image-stack")
			observedPath := filepath.Join(workDir, "observed-stack")
			for name, content := range map[string]string{
				"pyproject.toml": "[project]\nname='fixture'\nversion='0.1.0'\n",
				"uv.lock":        "version = 1\n",
				"image-stack":    "image-owned",
			} {
				if err := os.WriteFile(filepath.Join(workDir, name), []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			binDir := t.TempDir()
			// Model the visible effect of project setup without downloading packages.
			if err := os.WriteFile(filepath.Join(binDir, "uv"), []byte("#!/bin/sh\n[ \"$1\" = sync ] || exit 91\nprintf project-owned > \"$STACK_FILE\"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			job := cloud.AgentJob{
				ID: 9811, RunID: 9812, SetupPolicy: policy,
				Command: "cat \"$STACK_FILE\" > \"$OBSERVED_STACK\"",
				Env: []string{
					"PATH=" + binDir + ":" + os.Getenv("PATH"),
					"STACK_FILE=" + stackPath,
					"OBSERVED_STACK=" + observedPath,
				},
			}
			cfg := singleJobConfigForAgentJob(job, jobSequenceConfig{LogDir: t.TempDir()}, workDir, 10*time.Second)
			cfg.SkipProbes = true
			cfg.SetupTimeout = 5 * time.Second
			cfg.GPUIdleTimeout = 0
			cfg.StdoutSilenceTimeout = 0
			exit, err := runner.RunSingleJob(context.Background(), cfg)
			if err != nil || exit.ExitCode != 0 {
				t.Fatalf("rental execution: exit=%+v err=%v", exit, err)
			}
			observed, err := os.ReadFile(observedPath)
			if err != nil {
				t.Fatal(err)
			}
			want := "project-owned"
			if policy == "none" {
				want = "image-owned"
			}
			if string(observed) != want {
				t.Fatalf("rental command observed %q environment, want %q for setup policy %q", observed, want, policy)
			}
		})
	}
}

func TestRentalAttemptEnvironmentPreservesIsolatedScriptOwnership(t *testing.T) {
	installStallableFakeRclone(t, "isolated-script-ownership")
	for _, name := range []string{"SSH_CLIENT", "SSH2_CLIENT", "SSH_CONNECTION", "SSH_TTY"} {
		t.Setenv(name, "")
	}
	uv, err := exec.LookPath("uv")
	if err != nil {
		t.Skip("uv unavailable for the offline script fixture")
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable for the offline script fixture")
	}
	fakeTwoGPUSlotHost(t)
	for _, source := range []string{"attempt only", "job", "dotenv", "script"} {
		t.Run(source, func(t *testing.T) {
			job := isolationAttempt(t.TempDir(), 9813, 98130)
			if err := os.MkdirAll(job.Dir, 0o755); err != nil {
				t.Fatal(err)
			}
			job.Command = fmt.Sprintf("%q run --offline --script orchestrator.py", uv)
			job.SetupPolicy = "none"
			job.GPU = "0"
			job.GPUClass = "nvidia"
			job.Env = []string{"UV_PYTHON=" + python, "UV_PYTHON_DOWNLOADS=never", "UV_OFFLINE=1"}
			metadata := "# /// script\n# requires-python = \">=3.10\"\n# dependencies = []\n# [tool.weft]\n# isolated = true\n"
			switch source {
			case "job":
				job.Env = append(job.Env, "UV_PROJECT_ENVIRONMENT=.venv-user")
			case "dotenv":
				if err := os.WriteFile(filepath.Join(job.Dir, ".env"), []byte("UV_PROJECT_ENVIRONMENT=.venv-user\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			case "script":
				metadata += "# [tool.weft.env]\n# UV_PROJECT_ENVIRONMENT = \".venv-user\"\n"
			}
			script := metadata + "# ///\nimport os\nfrom pathlib import Path\nPath('workload-result').write_text(os.environ['UV_PROJECT_ENVIRONMENT'])\n"
			for name, body := range map[string]string{
				"pyproject.toml":  "[project]\nname='inspected-project'\nversion='0.1.0'\ndependencies=['torch==2.6.0']\n",
				"orchestrator.py": script,
			} {
				if err := os.WriteFile(filepath.Join(job.Dir, name), []byte(body), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			logDir := t.TempDir()
			cfg := singleJobConfigForAgentJob(job, jobSequenceConfig{LogDir: logDir}, job.Dir, 15*time.Second)
			cfg.OnPhase = nil
			cfg.SkipProbes = true
			cfg.SetupTimeout = 10 * time.Second
			cfg.GPUIdleTimeout = 0
			cfg.StdoutSilenceTimeout = 0
			exit, runErr := runner.RunSingleJob(context.Background(), cfg)
			log, _ := os.ReadFile(runner.NewJobPaths(logDir, job.ID).Log)
			result, readErr := os.ReadFile(filepath.Join(job.Dir, "workload-result"))
			if source == "attempt only" {
				if runErr != nil || exit.ExitCode != 0 || readErr != nil {
					t.Fatalf("agent bookkeeping blocked the isolated workload: exit=%+v err=%v result=%v\n%s", exit, runErr, readErr, log)
				}
				if got, want := string(result), filepath.Join(job.Dir, ".venv"); got != want {
					t.Fatalf("workload environment = %q, want attempt-private %q", got, want)
				}
			} else if runErr == nil || exit.ExitCode == 0 || !os.IsNotExist(readErr) {
				t.Fatalf("explicit %s environment redirection did not retain the import gate: exit=%+v err=%v result=%q read=%v\n%s", source, exit, runErr, result, readErr, log)
			}
		})
	}
}
