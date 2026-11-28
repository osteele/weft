package daemonapi

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
)

// The daemon submission path accepts the same --attr values the CLI does:
// attributes travel inside ops.QueueJobParams and are validated and stored
// identically to a `weft run` submission.
func TestSubmitJobRecordsAttributes(t *testing.T) {
	database := db.SetupTestDB(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	socketPath := fmt.Sprintf("/tmp/weft-daemonapi-%d-%d.sock", os.Getpid(), time.Now().UnixNano())
	t.Cleanup(func() { _ = os.Remove(socketPath) })
	server, err := StartServer(ctx, database, socketPath)
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	defer server.Close()

	attributes := map[string]string{"submitter": "agent-offload", "model": "gpt-5.2"}
	jobID, err := DialSubmitJob(ctx, server.socketPath, ops.QueueJobParams{
		WorkingDir:  "/tmp/project",
		Command:     "echo hi",
		Description: "daemon submit",
		Attributes:  attributes,
	})
	if err != nil {
		t.Fatalf("DialSubmitJob: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job == nil || job.Metadata == nil || !reflect.DeepEqual(job.Metadata.Attributes, attributes) {
		t.Fatalf("stored attributes = %+v, want %v", job, attributes)
	}

	if _, err := DialSubmitJob(ctx, server.socketPath, ops.QueueJobParams{
		WorkingDir: "/tmp/project",
		Command:    "echo hi",
		Attributes: map[string]string{"Submitter": "agent"},
	}); err == nil {
		t.Fatal("daemon submit accepted invalid attributes")
	}
}
