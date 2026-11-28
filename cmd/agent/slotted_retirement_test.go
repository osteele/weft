package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

// An acknowledged request stays unstarted when any concurrent slot retires
// the rental. Without retirement, the same late request runs after the slots.
func TestSlottedRetirementLeavesAcknowledgedJobsUnstarted(t *testing.T) {
	for _, retire := range []bool{true, false} {
		name := "without retirement"
		if retire {
			name = "with retirement"
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_STATE_HOME", t.TempDir())
			fakeTwoGPUSlotHost(t)
			previousInterval := midJobDrainInterval
			midJobDrainInterval = 5 * time.Millisecond
			t.Cleanup(func() { midJobDrainInterval = previousInterval })

			tarballs := t.TempDir()
			writeSourceTarball(t, tarballs, "late.tar.gz", map[string]string{"late.sh": "printf ran > late-ran\n"})
			// The workload declares torch in PEP 723 metadata, so the runner
			// owns a torch preflight before the user command.
			writeSourceTarball(t, tarballs, "slot.tar.gz", map[string]string{
				"workload.py": "# /// script\n# dependencies = [\"torch\"]\n# ///\nprint('user command ran')\n",
			})
			installSourceObjectRclone(t, tarballs)
			resetSourceUpdateState(t)
			store := installFakeGraceStore(t)
			const instanceID int64 = 9953
			const lateID int64 = 659
			late := cloud.AgentJob{ID: lateID, RunID: 759, Command: "sh late.sh"}
			lateDir := attemptProjectDir(t.TempDir(), late)
			store.putJobsRequest(t, instanceID, "late-during-slots", pinnedJobsRequest(late, lateDir, "sources/late.tar.gz"))

			// Slotted jobs run from pinned attempt directories, as a
			// protocol-6 controller names them; register each payload the
			// way boot admission does before the sequence starts.
			slotBase := t.TempDir()
			pinnedSlot := func(job cloud.AgentJob) cloud.AgentJob {
				dir := attemptProjectDir(slotBase, job)
				job.Dir = dir
				job.SetupPolicy = "none"
				job.SourceMounts = []cloud.SourceMount{{RemoteDir: dir, R2Key: "sources/slot.tar.gz"}}
				if err := applySourceUpdate("", controlplane.SourceUpdate{RemoteDir: dir, R2Key: "sources/slot.tar.gz"}); err != nil {
					t.Fatalf("install pinned slot source for job %d: %v", job.ID, err)
				}
				return job
			}
			bin := t.TempDir()
			probe := "exit 0"
			if retire {
				probe = "exec sleep 30"
			}
			bash := "#!/bin/sh\ncase \"$*\" in\n  *\"weft: torch preflight:\"*) " + probe + " ;;\n  *) exec /bin/bash \"$@\" ;;\nesac\n"
			if err := os.WriteFile(filepath.Join(bin, "bash"), []byte(bash), 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

			logDir := t.TempDir()
			deadline := pinnedSlot(cloud.AgentJob{ID: 657, RunID: 757, Command: "python3 workload.py", SlotGPU: true, GPU: "0", GPUCount: 1})
			otherCommand := "sleep 1"
			if !retire {
				otherCommand = "true"
			}
			other := pinnedSlot(cloud.AgentJob{ID: 658, RunID: 758, Command: otherCommand, SlotGPU: true, GPU: "1", GPUCount: 1})
			result := runSlottedJobSequence([]cloud.AgentJob{deadline, other}, jobSequenceConfig{
				InstanceID: instanceID, Provider: "vastai", LogDir: logDir,
				SetupTimeout: 2 * time.Second, StartTime: time.Now(), SkipWorkdirDeletion: true,
			})

			store.requireAccepted(t, instanceID, "late-during-slots")
			latePaths := runner.NewJobPaths(logDir, lateID)
			lateRan := filepath.Join(lateDir, "late-ran")
			if retire {
				reason := runner.ReadFailureReasonFile(runner.NewJobPaths(logDir, deadline.ID).FailureReason)
				if !result.AnyInfraFailed || reason != db.FailureReasonInfraTorchEnvironmentTimeout {
					t.Fatalf("slot did not produce torch-environment retirement: result=%+v reason=%q", result, reason)
				}
				for label, path := range map[string]string{
					"started marker":           lateRan,
					"start metadata":           latePaths.Meta,
					"status file":              latePaths.Status,
					"completion record":        latePaths.Completion,
					"synthetic failure reason": latePaths.FailureReason,
				} {
					if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
						t.Errorf("acknowledged late job has %s at %s (stat error %v)", label, path, err)
					}
				}
				if _, ok := store.objects[r2keys.JobAttemptStarted(late.ID, late.RunID)]; ok {
					t.Error("acknowledged late job published a started marker")
				}
				if _, ok := store.objects[r2keys.JobAttemptComplete(late.ID, late.RunID)]; ok {
					t.Error("acknowledged late job published completion evidence")
				}
				if result.CompletionManifest == nil {
					t.Fatal("retirement omitted completion manifest")
				}
				found := false
				for _, entry := range result.CompletionManifest.Jobs {
					if entry.JobID == late.ID {
						found = true
						if entry.ExitCode != -1 || entry.UploadStatus != "unknown" {
							t.Errorf("unstarted job has execution outcome in manifest: %+v", entry)
						}
					}
				}
				if !found {
					t.Fatal("acknowledged late job missing from completion manifest")
				}
			} else {
				if result.AnyInfraFailed {
					t.Fatalf("healthy control unexpectedly retired: %+v", result)
				}
				body, err := os.ReadFile(lateRan)
				if err != nil || string(body) != "ran" {
					t.Fatalf("healthy control did not run late job: %q %v", body, err)
				}
				if _, err := os.Stat(latePaths.Status); err != nil {
					t.Fatalf("healthy control late job lacks status: %v", err)
				}
				if result.CompletionManifest == nil {
					t.Fatal("healthy control omitted completion manifest")
				}
				found := false
				for _, entry := range result.CompletionManifest.Jobs {
					found = found || entry.JobID == late.ID && entry.ExitCode == 0
				}
				if !found {
					t.Fatalf("healthy control manifest lacks completed late job: %+v", result.CompletionManifest.Jobs)
				}
			}
		})
	}
}
