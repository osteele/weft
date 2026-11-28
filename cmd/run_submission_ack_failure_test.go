package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
)

type failedSubmissionReceiptWriter struct {
	beforeWrite func()
}

func (w failedSubmissionReceiptWriter) Write([]byte) (int, error) {
	w.beforeWrite()
	return 0, io.ErrClosedPipe
}

func TestUnkeyedAdmissionRetainsRecoveryIdentityWhenReceiptWriteFails(t *testing.T) {
	database := db.SetupTestDB(t)
	inventory.UseTestHosts(t)
	resetRunGlobals(t)
	dir := useTempPendingSubmissionsDir(t)
	originalEnsure, originalRecord := ensureDaemonStartedFunc, recordQueuedJobMutationFunc
	t.Cleanup(func() {
		ensureDaemonStartedFunc, recordQueuedJobMutationFunc = originalEnsure, originalRecord
	})
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}
	runHost, runNoSync, runDir, runJSON = "host-alpha", true, t.TempDir(), true
	cmd := newRunTestCommand()
	var notice bytes.Buffer
	cmd.SetErr(&notice)
	cmd.SetOut(failedSubmissionReceiptWriter{beforeWrite: func() {
		if paths := pendingSubmissionRecordPaths(t, dir); len(paths) != 1 {
			t.Fatalf("recovery identity removed before acknowledgement: %v", paths)
		}
	}})
	if err := runRun(cmd, []string{"python train.py"}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("receipt error = %v, want closed-pipe acknowledgement failure", err)
	}
	if paths := pendingSubmissionRecordPaths(t, dir); len(paths) != 1 {
		t.Fatalf("failed acknowledgement lost its recovery record: %v", paths)
	}
	match := pendingIdentityTokenPattern.FindStringSubmatch(notice.String())
	if match == nil {
		t.Fatal("submission token was not exposed before admission")
	}
	jobID, found, err := db.FindJobIDBySubmitToken(database, match[1])
	if err != nil || !found {
		t.Fatalf("admitted job is not recoverable by its token: found=%v err=%v", found, err)
	}
	var jobs int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if jobs != 1 || jobID <= 0 {
		t.Fatalf("lost acknowledgement changed admission cardinality: jobs=%d job=%d", jobs, jobID)
	}
}
