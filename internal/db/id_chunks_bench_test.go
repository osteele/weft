package db

import (
	"os"
	"testing"
	"time"
)

// TestMeasurePopulateProjectRootsBatching logs how long the batched reader and
// a single statement binding every id take over a 25,000-job table, the size
// at which wb397 found a full-inventory poll spending most of its CPU binding
// parameters. It asserts nothing about time. Run it with
// WEFT_MEASURE_POPULATE=1 go test ./internal/db -run MeasurePopulate -v
func TestMeasurePopulateProjectRootsBatching(t *testing.T) {
	if os.Getenv("WEFT_MEASURE_POPULATE") == "" {
		t.Skip("set WEFT_MEASURE_POPULATE=1 to measure")
	}
	const n = 25000
	database := setupTestDB(t)
	seedWideJobTable(t, database, n)

	jobs := jobsWithIDs(n)
	start := time.Now()
	if err := PopulateProjectRoots(database, jobs); err != nil {
		t.Fatal(err)
	}
	batched := time.Since(start)

	ids := make([]any, 0, n)
	for _, job := range jobs {
		ids = append(ids, job.ID)
	}
	start = time.Now()
	rows, err := database.Query(`SELECT id, project_root FROM jobs WHERE id IN (`+sqlPlaceholders(len(ids))+`)`, ids...)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for rows.Next() {
		count++
	}
	rows.Close()
	single := time.Since(start)

	t.Logf("%d jobs: batched (%d per statement) %s; one statement binding all ids %s (read %d rows)",
		n, idBatchSize, batched, single, count)
}
