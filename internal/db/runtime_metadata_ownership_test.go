package db

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"
)

// Runtime evidence is producer-owned exact-attempt data recorded by
// RecordAttemptRuntimeObservation. The generic metadata setters accept a
// caller's whole JobMetadata snapshot, which may predate the attempt, predate
// its latest observation, or describe an entirely different attempt. These
// tests pin the ownership rule: a caller's Runtime is never written, the
// target attempt's own stored runtime is preserved atomically in SQL, and
// unplaced submission metadata never seeds runtime into a future attempt.

func storedRuntimeValue(t *testing.T, database *sql.DB, attemptID int64) sql.NullString {
	t.Helper()
	var runtime sql.NullString
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.runtime') FROM job_attempts WHERE id = ?`, attemptID).Scan(&runtime); err != nil {
		t.Fatal(err)
	}
	return runtime
}

// TestSetJobMetadataCannotCarryRuntimeAcrossRetry replays the defect: a
// metadata snapshot read from attempt A, then a retry to attempt B, then a
// late write of that stale snapshot must not carry A's runtime into B — while
// the unrelated resource update in the same snapshot still takes effect and A
// keeps its own evidence.
func TestSetJobMetadataCannotCarryRuntimeAcrossRetry(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	ctx := context.Background()
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-a", StartTime: 100, EndTime: 150}); err != nil {
		t.Fatal(err)
	}
	attempts, err := ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	stale := attempts[0].Metadata
	if stale == nil || stale.Runtime == nil {
		t.Fatalf("fixture did not surface runtime on attempt A: %+v", stale)
	}
	if err := RequeueByID(database, jobID); err != nil {
		t.Fatal(err)
	}
	retryID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if retryID == 0 || retryID == attemptID {
		t.Fatalf("retry did not create a distinct attempt: %d", retryID)
	}
	stale.Resource = &ResourceUsage{PeakRSSKB: ptrInt64(2048)}
	if err := SetJobMetadata(database, jobID, stale); err != nil {
		t.Fatal(err)
	}
	if carried := storedRuntimeValue(t, database, retryID); carried.Valid {
		t.Fatalf("stale metadata carried runtime into the retry attempt: %s", carried.String)
	}
	kept := storedRuntimeValue(t, database, attemptID)
	if !kept.Valid || !strings.Contains(kept.String, `"host":"worker-a"`) {
		t.Fatalf("attempt A lost its own runtime evidence: %s", kept.String)
	}
	var peak int64
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.resource.peak_rss_kb')
		FROM job_attempts WHERE id = ?`, retryID).Scan(&peak); err != nil {
		t.Fatal(err)
	}
	if peak != 2048 {
		t.Fatalf("unrelated resource update did not land on the retry: %d", peak)
	}
}

// TestSetJobMetadataCannotEraseOrRewindSameAttemptRuntime keeps ordinary
// metadata refreshes from touching the producer evidence recorded after the
// snapshot was taken: a pre-observation snapshot cannot erase it, and a
// running snapshot cannot rewind a completed observation — while unrelated
// attribute and resource changes still land.
func TestSetJobMetadataCannotEraseOrRewindSameAttemptRuntime(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	ctx := context.Background()
	// A snapshot taken before the worker reported has no runtime at all.
	attempts, err := ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	stale := attempts[0].Metadata
	if stale == nil || stale.Runtime != nil {
		t.Fatalf("fixture unexpectedly carried runtime: %+v", stale)
	}
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-a", StartTime: 1700000100}); err != nil {
		t.Fatal(err)
	}
	stale.Telemetry = &JobTelemetrySummary{WallDurationS: 12}
	if err := SetJobMetadata(database, jobID, stale); err != nil {
		t.Fatal(err)
	}
	running := storedRuntimeValue(t, database, attemptID)
	if !running.Valid || !strings.Contains(running.String, `"host":"worker-a"`) ||
		!strings.Contains(running.String, `"start_time":1700000100`) {
		t.Fatalf("metadata refresh erased producer runtime: %s", running.String)
	}

	// A snapshot taken while running cannot rewind the completed evidence.
	runningSnapshot := *stale
	runningSnapshot.Runtime = &AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-a", StartTime: 1700000100}
	cpus := 1.5
	runningSnapshot.Resource = &ResourceUsage{UserCPUSecs: &cpus}
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-a", StartTime: 1700000100, EndTime: 1700000250}); err != nil {
		t.Fatal(err)
	}
	if err := SetJobMetadata(database, jobID, &runningSnapshot); err != nil {
		t.Fatal(err)
	}
	completed := storedRuntimeValue(t, database, attemptID)
	if !completed.Valid ||
		!strings.Contains(completed.String, `"host":"worker-a"`) ||
		!strings.Contains(completed.String, `"start_time":1700000100`) ||
		!strings.Contains(completed.String, `"end_time":1700000250`) {
		t.Fatalf("metadata refresh rewound producer runtime: %s", completed.String)
	}
	var wall int64
	var userCPUs float64
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.telemetry.wall_duration_s'),
		json_extract(job_metadata, '$.resource.user_cpu_secs') FROM job_attempts WHERE id = ?`, attemptID).Scan(&wall, &userCPUs); err != nil {
		t.Fatal(err)
	}
	if wall != 12 || userCPUs != 1.5 {
		t.Fatalf("unrelated telemetry/resource updates did not land: wall=%d cpus=%v", wall, userCPUs)
	}
}

// TestSetJobAttemptMetadataCannotSeedOrRewindRuntime applies the same
// ownership rule to the exact-attempt setter: a struct naming another
// attempt's (even contradictory) evidence cannot overwrite this attempt's own
// evidence, and cannot seed runtime onto a retried attempt that has none —
// while unrelated source metadata still lands.
func TestSetJobAttemptMetadataCannotSeedOrRewindRuntime(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	ctx := context.Background()
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-a", StartTime: 100, EndTime: 150}); err != nil {
		t.Fatal(err)
	}
	stale := &JobMetadata{
		Runtime: &AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "ghost-worker", StartTime: 1, EndTime: 2},
		Source:  &JobSourceMetadata{Hash: "abc"},
	}
	if err := SetJobAttemptMetadata(database, jobID, attemptID, stale); err != nil {
		t.Fatal(err)
	}
	kept := storedRuntimeValue(t, database, attemptID)
	if !kept.Valid || !strings.Contains(kept.String, `"host":"worker-a"`) || !strings.Contains(kept.String, `"end_time":150`) {
		t.Fatalf("exact-attempt setter disturbed producer runtime: %s", kept.String)
	}
	var hash string
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.source.hash')
		FROM job_attempts WHERE id = ?`, attemptID).Scan(&hash); err != nil {
		t.Fatal(err)
	}
	if hash != "abc" {
		t.Fatalf("unrelated source update did not land: %q", hash)
	}

	// A retried attempt has no runtime until its own worker reports; the
	// exact-attempt setter cannot seed one there either.
	if err := RequeueByID(database, jobID); err != nil {
		t.Fatal(err)
	}
	retryID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if retryID == 0 || retryID == attemptID {
		t.Fatalf("retry did not create a distinct attempt: %d", retryID)
	}
	if err := SetJobAttemptMetadata(database, jobID, retryID, stale); err != nil {
		t.Fatal(err)
	}
	if seeded := storedRuntimeValue(t, database, retryID); seeded.Valid {
		t.Fatalf("exact-attempt setter seeded runtime onto the retry: %s", seeded.String)
	}
}

// TestUnplacedSubmissionMetadataDoesNotSeedRuntime keeps a caller-supplied
// Runtime out of the jobs row for an unplaced job, so submission metadata can
// never seed runtime evidence into a future attempt — while the submission
// attributes themselves are stored and carried onto the placed attempt.
func TestUnplacedSubmissionMetadataDoesNotSeedRuntime(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordDraftJob(database, "", "/tmp/draft", "true", "draft", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobMetadata(database, jobID, &JobMetadata{
		Attributes: map[string]string{"client": "preserved"},
		Runtime:    &AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "ghost-worker", StartTime: 1, EndTime: 2},
	}); err != nil {
		t.Fatal(err)
	}
	var onJobs sql.NullString
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.runtime') FROM jobs WHERE id = ?`, jobID).Scan(&onJobs); err != nil {
		t.Fatal(err)
	}
	if onJobs.Valid {
		t.Fatalf("jobs row stored caller runtime: %s", onJobs.String)
	}
	var client string
	if err := database.QueryRow(`SELECT COALESCE(json_extract(job_metadata, '$.attributes.client'), '')
		FROM jobs WHERE id = ?`, jobID).Scan(&client); err != nil {
		t.Fatal(err)
	}
	if client != "preserved" {
		t.Fatalf("submission metadata lost attributes: %q", client)
	}
	attemptID, err := CreateAttempt(database, jobID, "host-beta", nil, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if seeded := storedRuntimeValue(t, database, attemptID); seeded.Valid {
		t.Fatalf("future attempt was seeded with runtime: %s", seeded.String)
	}
}

func TestMetadataClearPreservesProducerRuntime(t *testing.T) {
	for _, exact := range []bool{false, true} {
		name := "latest attempt"
		if exact {
			name = "exact attempt"
		}
		t.Run(name, func(t *testing.T) {
			database, jobID, attemptID := runtimeObservationFixture(t)
			evidence := AttemptRuntimeObservation{
				SchemaVersion: AttemptRuntimeSchemaVersion,
				Host:          "worker-actual", StartTime: 100, EndTime: 200,
			}
			if _, err := RecordAttemptRuntimeObservation(t.Context(), database, jobID, attemptID, evidence); err != nil {
				t.Fatal(err)
			}
			var err error
			if exact {
				err = SetJobAttemptMetadata(database, jobID, attemptID, nil)
			} else {
				err = SetJobMetadata(database, jobID, nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			attempts, err := ListAttempts(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			meta := attempts[0].Metadata
			if meta == nil || meta.Runtime == nil || *meta.Runtime != evidence {
				t.Fatalf("metadata clear erased producer runtime: %+v", meta)
			}
			if len(meta.Attributes) != 0 {
				t.Fatalf("metadata clear retained caller-owned attributes: %+v", meta.Attributes)
			}
		})
	}
}

func TestWorkerAbsencePreservesUnknownRuntimeEvidence(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	if _, err := RecordAttemptRuntimeObservation(t.Context(), database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 100}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata =
		json_set(job_metadata, '$.runtime.runner_boot_id', 'boot-9') WHERE id = ?`, attemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := ObserveQueueWorkerAbsent(database, jobID, attemptID, time.Unix(2_000_000, 0), time.Minute, "worker absent"); err != nil {
		t.Fatal(err)
	}
	var boot string
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.runtime.runner_boot_id')
		FROM job_attempts WHERE id = ?`, attemptID).Scan(&boot); err != nil {
		t.Fatal(err)
	}
	attempts, err := ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	meta := attempts[0].Metadata
	if boot != "boot-9" || meta.Runtime == nil || meta.Runtime.Host != "worker-actual" || meta.Runtime.StartTime != 100 {
		t.Fatalf("worker absence rewrote producer evidence: boot=%q metadata=%+v", boot, meta)
	}
	if meta.Reconciliation == nil || meta.Reconciliation.StatusUnknownSince != 2_000_000 {
		t.Fatalf("worker absence observation was not recorded: %+v", meta.Reconciliation)
	}
}
