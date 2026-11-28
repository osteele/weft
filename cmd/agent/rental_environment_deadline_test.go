package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
)

func TestActualEnvironmentDeadlineClosesNativeRentalAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, probe          string
		userCommand, retired bool
	}{
		{name: "runner environment deadline", probe: "exec sleep 30", retired: true},
		{name: "resolver exit124 is not a runner deadline", probe: "exit 124"},
		{name: "user exit124 is not a runner deadline", userCommand: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_STATE_HOME", t.TempDir())
			t.Setenv("CUDA_VISIBLE_DEVICES", "0")
			fakeTwoGPUSlotHost(t)
			tarballs := t.TempDir()
			writeSourceTarball(t, tarballs, "source.tar.gz", map[string]string{"input.txt": "accepted immutable bytes\n"})
			installSourceObjectRclone(t, tarballs)
			resetSourceUpdateState(t)
			store := installFakeGraceStore(t)
			const instanceID int64 = 9951
			accepted := cloud.AgentJob{ID: 651, RunID: 751}
			acceptedDir := attemptProjectDir(t.TempDir(), accepted)
			store.putJobsRequest(t, instanceID, "accepted-before-failure", pinnedJobsRequest(accepted, acceptedDir, "sources/source.tar.gz"))
			poller := startJobRequestPoller("", instanceID)
			t.Cleanup(poller.Stop)
			poller.drain(nil)
			ackKey := controlplane.GraceCommandAckKey(instanceID, "accepted-before-failure")
			store.mu.Lock()
			_, acknowledged := store.objects[ackKey]
			store.mu.Unlock()
			if !acknowledged {
				t.Fatal("pre-existing request ACK missing from transport fixture")
			}

			workDir, logs, bin := t.TempDir(), t.TempDir(), t.TempDir()
			if err := os.WriteFile(filepath.Join(workDir, "pyproject.toml"), []byte("[project]\nname = \"deadline-fixture\"\nversion = \"0.1.0\"\ndependencies = [\"torch\"]\n"), 0600); err != nil {
				t.Fatal(err)
			}
			workload := "# /// script\n# dependencies = [\"torch\"]\n# ///\nfrom pathlib import Path\nPath('user-command-ran').write_text('started')\nraise SystemExit(124)\n"
			if err := os.WriteFile(filepath.Join(workDir, "workload.py"), []byte(workload), 0600); err != nil {
				t.Fatal(err)
			}
			script := "#!/bin/sh\ncase \"$*\" in\n  *\"weft: torch preflight:\"*) " + tc.probe + " ;;\n  *) exec /bin/bash \"$@\" ;;\nesac\n"
			if err := os.WriteFile(filepath.Join(bin, "bash"), []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			marker := filepath.Join(workDir, "user-command-ran")
			job := opsqueue.CommandJob{ID: 652, RunID: 752, Cmd: "python3 workload.py", GPU: "0", SetupPolicy: "none"}
			if tc.userCommand {
				job.Cmd = fmt.Sprintf("printf started > %q; exit 124", marker)
				job.GPU = ""
				job.Env = []string{"CUDA_VISIBLE_DEVICES="}
			}
			// Only the deadline case needs a short environment bound. The
			// others must finish their probe or command inside it even on a
			// loaded test host, where a one-second bound expired before a
			// resolver that exits immediately had run.
			setupTimeout, wallTime := 30*time.Second, time.Minute
			if tc.retired {
				setupTimeout, wallTime = time.Second, 5*time.Second
			}
			cfg := runner.SingleJobConfig{JobID: job.ID, Job: job, LogDir: logs, WorkingDir: workDir, SampleInterval: time.Hour, SetupTimeout: setupTimeout, WallTime: wallTime, SetupPrewarmed: true, SkipProbes: true,
				OnSetupFailure: rentalSetupFailureHandler("", instanceID, job.ID, job.RunID, poller)}
			ei, runErr := runner.RunSingleJob(context.Background(), cfg)
			if ei.ExitCode != 124 {
				t.Fatalf("actual process/preflight exit=%+v err=%v", ei, runErr)
			}
			paths := runner.NewJobPaths(logs, job.ID)
			record, err := runner.ReadCompletionRecord(paths)
			if err != nil {
				t.Fatal(err)
			}
			if record.RunID != job.RunID || record.RuntimeWorkingDir != workDir {
				t.Fatalf("terminal evidence lost original attempt/runtime: %+v", record)
			}
			if tc.retired && runner.ReadFailureReasonFile(paths.FailureReason) != db.FailureReasonInfraTorchEnvironmentTimeout {
				t.Fatal("actual environment deadline lost its typed infrastructure evidence")
			}
			if tc.userCommand {
				if body, err := os.ReadFile(marker); err != nil || string(body) != "started" {
					t.Fatalf("user exit control did not execute: %q %v", body, err)
				}
			} else if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("preflight failure ran the user command: %v", err)
			}
			if err := rentalAdmissionFailure("", instanceID); errors.Is(err, errRentalAdmissionClosed) != tc.retired {
				t.Fatalf("rental retirement=%v expected=%t", err, tc.retired)
			}
			pending := poller.TakePending()
			if len(pending) != 1 || pending[0].ID != accepted.ID || pending[0].RunID != accepted.RunID {
				t.Fatalf("already-accepted native custody was lost: %+v", pending)
			}
			if tc.retired {
				select {
				case <-poller.done:
				default:
					t.Fatal("terminal evidence published before native request poller joined")
				}
			}
			late := cloud.AgentJob{ID: 653, RunID: 753}
			lateDir := attemptProjectDir(t.TempDir(), late)
			store.putJobsRequest(t, instanceID, "late", pinnedJobsRequest(late, lateDir, "sources/source.tar.gz"))
			admitted, err := drainGraceJobRequests("", instanceID, nil)
			if tc.retired {
				if !errors.Is(err, errRentalAdmissionClosed) || len(admitted) != 0 || !store.hasJobsRequest(instanceID, "late") {
					t.Fatalf("expired rental accepted/discarded new work: jobs=%+v err=%v", admitted, err)
				}
			} else if err != nil || len(admitted) != 1 || admitted[0].RunID != late.RunID {
				t.Fatalf("non-deadline failure disabled healthy admission: jobs=%+v err=%v", admitted, err)
			}
		})
	}
}
