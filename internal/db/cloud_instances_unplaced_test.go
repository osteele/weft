package db

import (
	"context"
	"database/sql"
	"strings"
	"sync"
	"testing"
	"time"
)

// seedClosedOrphanedRetryIntent seeds the production incident shape with
// fictional identifiers: a job whose queued logical intent sits on a CLOSED,
// orphaned physical attempt that retains a nonempty historical inventory host,
// with accepted source metadata and submission controls on that attempt. The
// production ids (wj15707 / run 51287) are deliberately never used here.
func seedClosedOrphanedRetryIntent(t *testing.T, database *sql.DB, jobID int64) (closedAt int64) {
	t.Helper()
	insertTestJob(t, database, jobID, "python train.py", "/tmp/project", StatusQueued, withHost("host-retired"))
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusQueued, jobID); err != nil {
		t.Fatalf("set requested_status: %v", err)
	}
	meta := &JobMetadata{
		Source:          &JobSourceMetadata{Hash: "manifest-a", Pin: &JobSourcePinMetadata{Hash: "manifest-a", Roots: []JobSourcePinRootMetadata{{Hash: "root-a", R2Key: "root.tar.gz"}}}},
		Attributes:      map[string]string{"team": "core"},
		WallTimeSeconds: 3600,
	}
	if err := SetJobMetadata(database, jobID, meta); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}
	closedAt = time.Now().Add(-1 * time.Hour).Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ?, cloud_outcome = ? WHERE job_id = ?`,
		StatusCanceled, closedAt, AttemptOutcomeOrphaned, jobID,
	); err != nil {
		t.Fatalf("close attempt as orphaned: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE jobs SET placement_reasons = ? WHERE id = ?`,
		encodeStringSlice([]string{"cloud instance unavailable"}), jobID,
	); err != nil {
		t.Fatalf("set placement reasons: %v", err)
	}
	return closedAt
}

func countJobAttempts(t *testing.T, database *sql.DB, jobID int64) (count, maxNumber int) {
	t.Helper()
	if err := database.QueryRow(
		`SELECT COUNT(*), COALESCE(MAX(attempt_number), 0) FROM job_attempts WHERE job_id = ?`, jobID,
	).Scan(&count, &maxNumber); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	return count, maxNumber
}

// The authoritative view classifies the closed orphaned attempt as unplaced
// while intentionally retaining its historical host, so the row must be
// discoverable through ListUnplacedJobs and the Job unplaced predicates even
// though its host column is nonempty.
func TestListUnplacedJobsIncludesClosedOrphanedHistoricalHost(t *testing.T) {
	database := SetupTestDB(t)
	jobID := int64(8801)
	seedClosedOrphanedRetryIntent(t, database, jobID)

	var effectiveKind string
	if err := database.QueryRow(
		`SELECT effective_target_kind FROM job_status WHERE id = ?`, jobID,
	).Scan(&effectiveKind); err != nil {
		t.Fatalf("read effective_target_kind: %v", err)
	}
	if effectiveKind != string(JobTargetUnplaced) {
		t.Fatalf("effective_target_kind = %q, want %q", effectiveKind, JobTargetUnplaced)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	// The historical host is a retained fact, not a current placement.
	if job.Host != "host-retired" {
		t.Fatalf("historical host = %q, want %q (must stay visible)", job.Host, "host-retired")
	}
	if got := job.TargetKind(); got != JobTargetUnplaced {
		t.Fatalf("TargetKind() = %q, want %q", got, JobTargetUnplaced)
	}
	if !job.IsUnplacedQueued() {
		t.Fatal("IsUnplacedQueued() = false, want true for the stranded retry intent")
	}
	if !job.IsUnplacedAwaitingPlacement() {
		t.Fatal("IsUnplacedAwaitingPlacement() = false, want true for the stranded retry intent")
	}

	jobs, err := ListUnplacedJobs(t.Context(), database)
	if err != nil {
		t.Fatalf("ListUnplacedJobs: %v", err)
	}
	if len(jobs) != 1 || jobs[0].ID != jobID {
		t.Fatalf("ListUnplacedJobs = %#v, want only job %d", jobs, jobID)
	}
}

func TestAssignJobHostPreservesTerminalAttemptWithUnknownEnd(t *testing.T) {
	database := SetupTestDB(t)
	const jobID = int64(8810)
	seedClosedOrphanedRetryIntent(t, database, jobID)
	if _, err := database.Exec(`UPDATE job_attempts SET end_time = 0 WHERE job_id = ?`, jobID); err != nil {
		t.Fatal(err)
	}
	var oldID int64
	if err := database.QueryRow(`SELECT id FROM job_attempts WHERE job_id = ?`, jobID).Scan(&oldID); err != nil {
		t.Fatal(err)
	}
	assigned, err := AssignJobHost(database, jobID, "host-alpha")
	if err != nil || !assigned {
		t.Fatalf("assign queued intent over terminal attempt: assigned=%v err=%v", assigned, err)
	}
	var oldStatus, oldHost, oldOutcome string
	var oldEnd int64
	if err := database.QueryRow(`SELECT status, host, cloud_outcome, end_time FROM job_attempts WHERE id = ?`, oldID).Scan(&oldStatus, &oldHost, &oldOutcome, &oldEnd); err != nil {
		t.Fatal(err)
	}
	if oldStatus != StatusCanceled || oldHost != "host-retired" || oldOutcome != AttemptOutcomeOrphaned || oldEnd != 0 {
		t.Fatalf("terminal history changed: %s/%s/%s/end=%d", oldStatus, oldHost, oldOutcome, oldEnd)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != StatusQueued || job.Host != "host-alpha" || job.LatestRunID == nil || *job.LatestRunID == oldID {
		t.Fatalf("retry did not get a fresh queued inventory attempt: %+v", job)
	}
	if count, maxNumber := countJobAttempts(t, database, jobID); count != 2 || maxNumber != 2 {
		t.Fatalf("attempt count/max = %d/%d, want 2/2", count, maxNumber)
	}
}

// AssignJobHost on the stranded shape must open exactly one fresh queued
// attempt on the selected inventory host, keep the closed attempt and its
// historical host/outcome untouched as history, carry forward the accepted
// source pin/attributes/limits, and leave the job dispatchable through the
// normal host queue path. Repeated or competing assignment must be refused.
func TestAssignJobHostRequeuesClosedOrphanedAttemptOnFreshQueuedAttempt(t *testing.T) {
	database := SetupTestDB(t)
	jobID := int64(8802)
	closedAt := seedClosedOrphanedRetryIntent(t, database, jobID)

	var oldID int64
	var oldStatus, oldHost, oldOutcome string
	var oldEnd any
	var oldMeta sql.NullString
	if err := database.QueryRow(
		`SELECT id, status, host, end_time, COALESCE(cloud_outcome, ''), COALESCE(job_metadata, '')
		 FROM job_attempts WHERE job_id = ?`, jobID,
	).Scan(&oldID, &oldStatus, &oldHost, &oldEnd, &oldOutcome, &oldMeta); err != nil {
		t.Fatalf("snapshot old attempt: %v", err)
	}
	if oldStatus != StatusCanceled || oldOutcome != AttemptOutcomeOrphaned || oldHost != "host-retired" {
		t.Fatalf("fixture old attempt = %s/%s/%s, want canceled/orphaned/host-retired", oldStatus, oldOutcome, oldHost)
	}

	assigned, err := AssignJobHost(database, jobID, "host-alpha")
	if err != nil {
		t.Fatalf("AssignJobHost: %v", err)
	}
	if !assigned {
		t.Fatal("AssignJobHost = false, want assignment of the eligible unplaced retry intent")
	}

	count, maxNumber := countJobAttempts(t, database, jobID)
	if count != 2 || maxNumber != 2 {
		t.Fatalf("attempts after assignment = %d (max %d), want exactly one fresh attempt (2, max 2)", count, maxNumber)
	}

	// Old attempt preserved verbatim as history.
	var gotStatus, gotHost, gotOutcome string
	var gotEnd any
	var gotMeta sql.NullString
	if err := database.QueryRow(
		`SELECT status, host, end_time, COALESCE(cloud_outcome, ''), COALESCE(job_metadata, '')
		 FROM job_attempts WHERE id = ?`, oldID,
	).Scan(&gotStatus, &gotHost, &gotEnd, &gotOutcome, &gotMeta); err != nil {
		t.Fatalf("re-read old attempt: %v", err)
	}
	if gotStatus != oldStatus || gotHost != oldHost || gotOutcome != oldOutcome || gotMeta != oldMeta {
		t.Fatalf("old attempt mutated: status %s->%s host %s->%s outcome %s->%s",
			oldStatus, gotStatus, oldHost, gotHost, oldOutcome, gotOutcome)
	}
	if got, ok := gotEnd.(int64); !ok || got != closedAt {
		t.Fatalf("old attempt end_time = %v, want %d", gotEnd, closedAt)
	}

	// Fresh attempt: open, queued, bound to the selected inventory host.
	var newStatus, newHost string
	var newEnd, newLaunch any
	var targetHost, targetKind string
	if err := database.QueryRow(
		`SELECT status, host, end_time, launch_id FROM job_attempts
		 WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`, jobID,
	).Scan(&newStatus, &newHost, &newEnd, &newLaunch); err != nil {
		t.Fatalf("read fresh attempt: %v", err)
	}
	if newStatus != StatusQueued || newHost != "host-alpha" {
		t.Fatalf("fresh attempt = %s on %q, want queued on host-alpha", newStatus, newHost)
	}
	if newEnd != nil || newLaunch != nil {
		t.Fatalf("fresh attempt end_time=%v launch_id=%v, want both nil (open inventory attempt)", newEnd, newLaunch)
	}
	if err := database.QueryRow(
		`SELECT et.host, et.kind FROM job_attempts ja
		 JOIN execution_targets et ON et.id = ja.target_id
		 WHERE ja.job_id = ? ORDER BY ja.attempt_number DESC LIMIT 1`, jobID,
	).Scan(&targetHost, &targetKind); err != nil {
		t.Fatalf("read fresh attempt execution target: %v", err)
	}
	if targetHost != "host-alpha" || targetKind != string(ExecutionTargetInventoryHost) {
		t.Fatalf("fresh attempt target = %s/%s, want host-alpha/inventory_host", targetHost, targetKind)
	}

	// Job now reads as placed on the inventory host with intent metadata intact.
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID after assignment: %v", err)
	}
	if job.Status != StatusQueued || job.Host != "host-alpha" {
		t.Fatalf("job after assignment = %s on %q, want queued on host-alpha", job.Status, job.Host)
	}
	if got := job.TargetKind(); got != JobTargetInventoryHost {
		t.Fatalf("TargetKind() = %q, want inventory_host", got)
	}
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil || job.Metadata.Source.Pin.Hash != "manifest-a" {
		t.Fatalf("source pin lost on fresh attempt: %+v", job.Metadata)
	}
	if got := job.Metadata.Attributes["team"]; got != "core" {
		t.Fatalf("attributes lost on fresh attempt: %v", job.Metadata.Attributes)
	}
	if job.Metadata.WallTimeSeconds != 3600 {
		t.Fatalf("wall_time_seconds = %d, want carried-forward 3600", job.Metadata.WallTimeSeconds)
	}
	if len(job.PlacementReasons) != 0 {
		t.Fatalf("placement reasons = %v, want cleared by assignment", job.PlacementReasons)
	}

	// The fresh attempt dispatches through the normal host queue path.
	unsynced, err := ListUnsyncedQueuedJobs(context.Background(), database, "host-alpha")
	if err != nil {
		t.Fatalf("ListUnsyncedQueuedJobs: %v", err)
	}
	found := false
	for _, j := range unsynced {
		if j.ID == jobID {
			found = true
		}
	}
	if !found {
		t.Fatalf("job %d missing from ListUnsyncedQueuedJobs(host-alpha) = %#v", jobID, unsynced)
	}

	// No longer in the unplaced pool.
	jobs, err := ListUnplacedJobs(t.Context(), database)
	if err != nil {
		t.Fatalf("ListUnplacedJobs after assignment: %v", err)
	}
	for _, j := range jobs {
		if j.ID == jobID {
			t.Fatalf("job %d still listed as unplaced after assignment", jobID)
		}
	}

	// Repeated and competing assignment must not claim the job again.
	for _, host := range []string{"host-alpha", "host-beta"} {
		assigned, err := AssignJobHost(database, jobID, host)
		if err != nil {
			t.Fatalf("competing AssignJobHost(%s): %v", host, err)
		}
		if assigned {
			t.Fatalf("competing AssignJobHost(%s) claimed an already-assigned job", host)
		}
	}
	count, maxNumber = countJobAttempts(t, database, jobID)
	if count != 2 || maxNumber != 2 {
		t.Fatalf("attempts after competing assignment = %d (max %d), want no duplicates", count, maxNumber)
	}
	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID after competing assignment: %v", err)
	}
	if job.Host != "host-alpha" {
		t.Fatalf("host after competing assignment = %q, want unchanged host-alpha", job.Host)
	}
}

// Existing fences hold on the stranded shape: requested terminal statuses and
// pending placement intent must stay refused, with no attempt created.
func TestAssignJobHostRefusesStrandedRetryIntentUnderFences(t *testing.T) {
	t.Run("requested canceled", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := int64(8803)
		seedClosedOrphanedRetryIntent(t, database, jobID)
		if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusCanceled, jobID); err != nil {
			t.Fatalf("set requested_status: %v", err)
		}

		assigned, err := AssignJobHost(database, jobID, "host-alpha")
		if err != nil {
			t.Fatalf("AssignJobHost: %v", err)
		}
		if assigned {
			t.Fatal("AssignJobHost claimed a job whose requested status is canceled")
		}
		count, _ := countJobAttempts(t, database, jobID)
		if count != 1 {
			t.Fatalf("attempts = %d, want none created behind the cancel fence", count)
		}
	})

	t.Run("pending placement intent", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := int64(8806)
		seedClosedOrphanedRetryIntent(t, database, jobID)
		if err := SetAttemptPendingStatus(database, jobID, StatusPendingPlacement); err != nil {
			t.Fatalf("SetAttemptPendingStatus: %v", err)
		}

		assigned, err := AssignJobHost(database, jobID, "host-alpha")
		if err != nil {
			t.Fatalf("AssignJobHost: %v", err)
		}
		if assigned {
			t.Fatal("AssignJobHost claimed a job with a pending placement intent")
		}
		count, _ := countJobAttempts(t, database, jobID)
		if count != 1 {
			t.Fatalf("attempts = %d, want none created behind the pending fence", count)
		}

		// Sanity: once the pending marker clears, the same shape assigns — the
		// fence, not the stranded shape, is what refused the claim.
		if _, err := database.Exec(`UPDATE job_attempts SET pending_status = NULL WHERE job_id = ?`, jobID); err != nil {
			t.Fatalf("clear pending: %v", err)
		}
		assigned, err = AssignJobHost(database, jobID, "host-alpha")
		if err != nil {
			t.Fatalf("AssignJobHost after clearing the fence: %v", err)
		}
		if !assigned {
			t.Fatal("AssignJobHost = false after clearing the pending fence, want assigned")
		}
	})
}

// The cordon fence also applies to the stranded retry shape.
func TestAssignJobHostSkipsCordonedTargetForStrandedRetryIntent(t *testing.T) {
	database := SetupTestDB(t)
	jobID := int64(8804)
	seedClosedOrphanedRetryIntent(t, database, jobID)
	if err := SetInventoryExecutionTargetCordoned(database, "host-alpha", true, "driver upgrade"); err != nil {
		t.Fatalf("SetInventoryExecutionTargetCordoned: %v", err)
	}

	assigned, err := AssignJobHost(database, jobID, "host-alpha")
	if err != nil {
		t.Fatalf("AssignJobHost: %v", err)
	}
	if assigned {
		t.Fatal("AssignJobHost assigned to a cordoned inventory target")
	}
	count, _ := countJobAttempts(t, database, jobID)
	if count != 1 {
		t.Fatalf("attempts = %d, want none created for a cordoned target", count)
	}
}

// Assignment remains an in-place stamp while the latest attempt is open; no
// fresh attempt may be created for that shape.
func TestAssignJobHostStampsOpenQueuedAttemptWithoutNewAttempt(t *testing.T) {
	for _, end := range []sql.NullInt64{{}, {Int64: 0, Valid: true}} {
		name := "null end time"
		if end.Valid {
			name = "zero end time"
		}
		t.Run(name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
			if err != nil {
				t.Fatalf("RecordQueuedWithGPU: %v", err)
			}
			if _, err := CreateAttempt(database, jobID, "", nil, StatusQueued); err != nil {
				t.Fatalf("CreateAttempt: %v", err)
			}
			if end.Valid {
				if _, err := database.Exec(`UPDATE job_attempts SET end_time = 0 WHERE job_id = ?`, jobID); err != nil {
					t.Fatalf("record zero end time: %v", err)
				}
			}
			assigned, err := AssignJobHost(database, jobID, "host-alpha")
			if err != nil {
				t.Fatalf("AssignJobHost: %v", err)
			}
			if !assigned {
				t.Fatal("AssignJobHost = false, want open queued attempt assignment")
			}
			count, maxNumber := countJobAttempts(t, database, jobID)
			if count != 1 || maxNumber != 1 {
				t.Fatalf("attempts = %d (max %d), want the open attempt stamped in place", count, maxNumber)
			}
			var status, host string
			var gotEnd sql.NullInt64
			if err := database.QueryRow(
				`SELECT status, host, end_time FROM job_attempts WHERE job_id = ?`, jobID,
			).Scan(&status, &host, &gotEnd); err != nil {
				t.Fatalf("read stamped attempt: %v", err)
			}
			if status != StatusQueued || host != "host-alpha" || gotEnd != end {
				t.Fatalf("stamped attempt = %s on %q end %v, want queued/host-alpha/end %v", status, host, gotEnd, end)
			}
		})
	}
}

func TestJobTargetKindUsesAuthoritativeLegacyRentalClassification(t *testing.T) {
	for _, host := range []string{"vastai:17", "runpod:17", "rental:17"} {
		t.Run(host, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, err := RecordQueued(database, host, "/tmp/project", "echo queued", "legacy rental")
			if err != nil {
				t.Fatal(err)
			}
			job, err := GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.TargetKind() != JobTargetRentalInstance || job.HasInventoryHost() {
				t.Fatalf("legacy rental classified as %q (inventory=%t)", job.TargetKind(), job.HasInventoryHost())
			}
			var kind string
			if err := database.QueryRow(`SELECT effective_target_kind FROM job_status WHERE id = ?`, jobID).Scan(&kind); err != nil {
				t.Fatal(err)
			}
			if kind != string(JobTargetRentalInstance) {
				t.Fatalf("authoritative legacy kind = %q, want rental_instance", kind)
			}
		})
	}
}

// Concurrent claims of the same stranded job serialize on the transaction:
// exactly one caller wins, the rest observe the claimed job, and only one
// fresh attempt exists.
func TestAssignJobHostConcurrentClaimCreatesSingleAttempt(t *testing.T) {
	database := SetupTestDB(t)
	jobID := int64(8805)
	seedClosedOrphanedRetryIntent(t, database, jobID)

	UseWALWriterForTest(t, database)
	contender := OpenSQLiteBusyObserverForTest(t, database, 30000, func() {})

	const rivals = 4
	results := make([]bool, rivals)
	errs := make([]error, rivals)
	var wg sync.WaitGroup
	for i := 0; i < rivals; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = AssignJobHost(contender, jobID, "host-alpha")
		}(i)
	}
	wg.Wait()

	winners := 0
	for i := 0; i < rivals; i++ {
		if errs[i] != nil {
			t.Fatalf("AssignJobHost rival %d: %v", i, errs[i])
		}
		if results[i] {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("concurrent claims won by %d callers, want exactly one", winners)
	}
	count, maxNumber := countJobAttempts(t, database, jobID)
	if count != 2 || maxNumber != 2 {
		t.Fatalf("attempts after concurrent claims = %d (max %d), want the single fresh attempt", count, maxNumber)
	}
	var host string
	if err := database.QueryRow(
		`SELECT host FROM job_status WHERE id = ?`, jobID,
	).Scan(&host); err != nil {
		t.Fatalf("read job host: %v", err)
	}
	if host != "host-alpha" {
		t.Fatalf("host after concurrent claims = %q, want host-alpha", host)
	}
}
func TestStagingTimeoutRequeuesUnplacedAndExcludesFailedHost(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "true", "staging retry", "")
	if err != nil {
		t.Fatal(err)
	}
	runID := stagingAttemptID(t, database, jobID, "host-alpha")
	requeued, capped, err := RequeueStagingTimeoutToUnplaced(database, jobID, runID, time.Now().Unix())
	if err != nil || !requeued || capped {
		t.Fatalf("first timeout = requeued:%v capped:%v err:%v", requeued, capped, err)
	}
	freshID := stagingAttemptID(t, database, jobID, "")
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.TargetKind() != JobTargetUnplaced || freshID == runID {
		t.Fatalf("job after timeout = target:%s attempt:%d, want fresh unplaced attempt", job.TargetKind(), freshID)
	}
	excluded, err := FailedStagingTimeoutHosts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := excluded["host-alpha"]; !ok {
		t.Fatalf("staging-timeout exclusion = %v, missing host-alpha", excluded)
	}
	assigned, err := AssignJobHost(database, jobID, "host-alpha")
	if err != nil || assigned {
		t.Fatalf("AssignJobHost to failed host = (%v, %v), want refusal", assigned, err)
	}
	assigned, err = AssignJobHost(database, jobID, "host-beta")
	if err != nil || !assigned {
		t.Fatalf("AssignJobHost to other host = (%v, %v), want assignment", assigned, err)
	}
}

func TestStagingTimeoutCapAndTerminalIntent(t *testing.T) {
	for _, terminal := range []string{StatusCanceled, StatusKilled} {
		t.Run("does_not_reopen_"+terminal, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, err := RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "true", "terminal", "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, terminal, jobID); err != nil {
				t.Fatal(err)
			}
			runID := stagingAttemptID(t, database, jobID, "host-alpha")
			requeued, _, err := RequeueStagingTimeoutToUnplaced(database, jobID, runID, time.Now().Unix())
			if err != nil || requeued {
				t.Fatalf("terminal timeout = requeued:%v err:%v", requeued, err)
			}
			count, _ := countJobAttempts(t, database, jobID)
			if count != 1 {
				t.Fatalf("terminal job attempts = %d, want 1", count)
			}
		})
	}
	database := SetupTestDB(t)
	jobID, err := RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "true", "cap", "")
	if err != nil {
		t.Fatal(err)
	}
	for i, host := range []string{"host-alpha", "host-beta"} {
		runID := stagingAttemptID(t, database, jobID, host)
		requeued, capped, err := RequeueStagingTimeoutToUnplaced(database, jobID, runID, time.Now().Unix())
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 && !requeued {
			t.Fatal("first timeout did not requeue")
		}
		if i == 1 && (!capped || requeued) {
			t.Fatalf("second timeout = requeued:%v capped:%v, want cap without requeue", requeued, capped)
		}
	}
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	reasons := strings.Join(job.PlacementReasons, " ")
	if !strings.Contains(reasons, "cap of 2 staging-timeout attempts") {
		t.Fatalf("placement reasons = %q, want named cap", reasons)
	}
	if !strings.Contains(job.PlacementBlockedJSON, "cap of 2 staging-timeout attempts") {
		t.Fatalf("structured blocker = %q, want named cap", job.PlacementBlockedJSON)
	}
	count, _ := countJobAttempts(t, database, jobID)
	if count != 2 {
		t.Fatalf("attempt count after cap = %d, want 2", count)
	}
}
func stagingAttemptID(t *testing.T, database *sql.DB, jobID int64, host string) int64 {
	t.Helper()
	var attemptID int64
	if err := database.QueryRow(`SELECT id FROM job_attempts WHERE job_id = ?
		ORDER BY attempt_number DESC LIMIT 1`, jobID).Scan(&attemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET host = ? WHERE id = ?`, host, attemptID); err != nil {
		t.Fatal(err)
	}
	return attemptID
}
