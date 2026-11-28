package cmd

import (
	"context"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// The per-job disk-estimate view must be a real shared-estimator breakdown
// with named uncertainty states and verbatim recorded placement evidence —
// not a flat sum and not a reconstruction of earlier grouped queries.
func TestBuildJobDiskEstimateReport_NamesStatesAndRecordedQueries(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python bench.py", "", "")
	if err != nil {
		t.Fatal(err)
	}
	digest := strings.Repeat("c", 64)
	if err := db.InsertJobPayload(database, db.JobPayload{
		JobID: jobID, Name: "dataset", StoredPath: "payloads/" + digest,
		SizeBytes: 60_000_000_000, SHA256: digest, R2Key: "assets/" + digest,
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobPlacementReasons(database, jobID, []string{
		"no offers satisfy disk_space>=138",
		"waiting on gpu class",
	}); err != nil {
		t.Fatal(err)
	}

	report, err := buildJobDiskEstimateReport(context.Background(), database, jobID, nil, "")
	if err != nil {
		t.Fatalf("buildJobDiskEstimateReport: %v", err)
	}

	est := report.Estimate
	want := 60 + est.Overhead.GB
	if est.RequiredGB != want || est.InputTotalGB != want {
		t.Fatalf("current requirement = %d, input total = %d; want payload plus applicable overhead %d, independent of the recorded 138 GB query", est.RequiredGB, est.InputTotalGB, want)
	}
	if est.Payloads.GB != 60 {
		t.Fatalf("payloads gb = %d, want 60 (ceil of the recorded payload bytes)", est.Payloads.GB)
	}
	if len(report.RecordedDiskQueries) != 1 || report.RecordedDiskQueries[0] != "no offers satisfy disk_space>=138" {
		t.Fatalf("recorded queries = %v, want only the disk-reason verbatim", report.RecordedDiskQueries)
	}
}
