package db

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPredictFailureModesCancelsWhileWaitingForConnection(t *testing.T) {
	database := setupTestDB(t)
	for range 3 {
		jobID, err := RecordQueuedWithGPU(database, "host-alpha", "/tmp/predict-cancellation", "python train.py", "history", "a100")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`UPDATE job_attempts SET error_diagnosis = ?, exit_code = 1, end_time = 2000 WHERE job_id = ? AND end_time IS NULL`, `{"pattern":"module_not_found"}`, jobID); err != nil {
			t.Fatal(err)
		}
	}
	positive, err := PredictFailureModes(t.Context(), database, "python train.py", "host-alpha", "a100")
	if err != nil {
		t.Fatal(err)
	}
	if len(positive) != 1 || positive[0].Mode != "module_not_found" || positive[0].Scope != "command+host" || positive[0].Failures != 3 || positive[0].Total != 3 {
		t.Fatalf("live prediction = %+v, want three command/host failures", positive)
	}

	database.SetMaxOpenConns(1)
	occupied, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	// Release a context-blind implementation so the regression fails rather
	// than hanging the suite indefinitely.
	release := time.AfterFunc(2*time.Second, func() { _ = occupied.Close() })
	defer release.Stop()
	before := database.Stats().WaitCount
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	predictions, err := PredictFailureModes(ctx, database, "python train.py", "host-alpha", "a100")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked prediction error = %v, want context.DeadlineExceeded", err)
	}
	if predictions != nil {
		t.Fatalf("canceled request returned predictions: %+v", predictions)
	}
	if database.Stats().WaitCount <= before {
		t.Fatal("fixture did not exercise a database connection wait")
	}
}
