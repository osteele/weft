package ops

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

// TestApplyQueueUpdateStagesEditedInputs pins the deferred-propagation half of
// the queued-edit contract on an inventory host: the queue runner stages no HF
// inputs itself, so a queued update published after an accepted input edit
// must stage the current selection with the same readiness contract as
// initial dispatch — before the executable update is published. Without this,
// the edit reports success while the host cache keeps only the superseded
// script-derived asset.
func TestApplyQueueUpdateStagesEditedInputs(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "staging-update-host"
	jobID, err := db.RecordQueued(database, host, "/tmp/project", "python train.py", "edited queued selection")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobInputs(database, jobID, []string{"hf:gpt2"}); err != nil {
		t.Fatalf("record edited inputs: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, host, nil, db.StatusQueued); err != nil {
		t.Fatalf("create queued attempt: %v", err)
	}

	runnerState := fmt.Sprintf(
		`{"agent_version":"test-agent","queue_protocol_version":%d,"queued_update_acknowledgment_version":1,"updated_at":%d,"pending":[],"current":null,"capabilities":[]}`,
		opsqueue.QueueProtocolVersion, time.Now().Unix(),
	)
	scanCount := 0
	mockSSHFunc(t, func(sshHost, command string) (string, string, int) {
		if sshHost != host {
			t.Fatalf("unexpected host %q", sshHost)
		}
		switch {
		case strings.Contains(command, opsqueue.StateFilePath()):
			return runnerState, "", 0
		case strings.Contains(command, "df -Pk"):
			return "20971520\n", "", 0
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			return "OK\n", "", 0
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			return "STATUS=0\n---STDERR---\n", "", 0
		case strings.Contains(command, "$_hfdl download --repo-type model"):
			return "", "", 0
		case strings.Contains(command, "du -sb"), strings.Contains(command, "ls -1d"):
			scanCount++
			if scanCount >= 2 {
				return "2048\tok\t/home/test/.cache/huggingface/hub/models--gpt2\n", "", 0
			}
			return "", "", 0
		default:
			return "", "", 0
		}
	})
	t.Cleanup(dataloc.SetDetachedPollIntervalForTest(time.Millisecond))

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load job: %v", err)
	}
	if err := applyQueueUpdate(database, job, 5*time.Second, 1); err != nil {
		t.Fatalf("applyQueueUpdate: %v", err)
	}

	asset := dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "gpt2"}
	entries, err := dataloc.FindAssetHosts(context.Background(), database, asset)
	if err != nil {
		t.Fatalf("FindAssetHosts: %v", err)
	}
	staged := false
	for _, entry := range entries {
		if entry.Host == host {
			staged = true
		}
	}
	if !staged {
		t.Fatalf("edited input hf:gpt2 was not staged on %s before the queued update was published; host entries: %+v", host, entries)
	}
}

// TestApplyQueueUpdateWithoutHFInputsStaysNoop guards the same boundary for a
// selection with no HF assets: the update must publish without any staging
// work, so an explicit clear or non-HF selection cannot regress updates.
func TestApplyQueueUpdateWithoutHFInputsStaysNoop(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "noop-update-host"
	jobID, err := db.RecordQueued(database, host, "/tmp/project", "echo hello", "metadata-only queued update")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, host, nil, db.StatusQueued); err != nil {
		t.Fatalf("create queued attempt: %v", err)
	}

	runnerState := fmt.Sprintf(
		`{"agent_version":"test-agent","queue_protocol_version":%d,"queued_update_acknowledgment_version":1,"updated_at":%d,"pending":[],"current":null,"capabilities":[]}`,
		opsqueue.QueueProtocolVersion, time.Now().Unix(),
	)
	sshCommands := 0
	mockSSHFunc(t, func(sshHost, command string) (string, string, int) {
		if sshHost != host {
			t.Fatalf("unexpected host %q", sshHost)
		}
		sshCommands++
		switch {
		case strings.Contains(command, opsqueue.StateFilePath()):
			return runnerState, "", 0
		default:
			return "", "", 0
		}
	})

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load job: %v", err)
	}
	if err := applyQueueUpdate(database, job, 5*time.Second, 1); err != nil {
		t.Fatalf("applyQueueUpdate: %v", err)
	}
	if sshCommands == 0 {
		t.Fatal("queued update was not published")
	}
}
