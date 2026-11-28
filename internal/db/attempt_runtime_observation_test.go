package db

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

// runtimeObservationFixture creates one queued job with a physical attempt,
// an optimistic controller-side start stamp, and unrelated metadata that must
// survive a runtime observation write.
func runtimeObservationFixture(t *testing.T) (*sql.DB, int64, int64) {
	t.Helper()
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/runtime", "true", "runtime evidence")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobMetadata(database, jobID, &JobMetadata{Attributes: map[string]string{"client": "preserved"}}); err != nil {
		t.Fatal(err)
	}
	if err := MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	attemptID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if attemptID == 0 {
		t.Fatal("fixture created no physical attempt")
	}
	// An optimistic/admission timestamp the controller wrote before the
	// worker ran. Runtime evidence must never be derived from it.
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = 1700000000 WHERE id = ?`, attemptID); err != nil {
		t.Fatal(err)
	}
	return database, jobID, attemptID
}

func storedRuntimeJSON(t *testing.T, database *sql.DB, attemptID int64) string {
	t.Helper()
	var raw sql.NullString
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.runtime') FROM job_attempts WHERE id = ?`, attemptID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if !raw.Valid {
		return ""
	}
	return raw.String
}

func TestRecordAttemptRuntimeObservationSeparatesProducerAndControlFacts(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	changed, err := RecordAttemptRuntimeObservation(context.Background(), database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1700000100})
	if err != nil || !changed {
		t.Fatalf("record runtime observation: changed=%v err=%v", changed, err)
	}
	attempts, err := ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if attempts[0].ID != attemptID || attempts[0].Metadata == nil || attempts[0].Metadata.Runtime == nil {
		t.Fatalf("typed decode lost runtime evidence: %+v", attempts[0].Metadata)
	}
	observed := attempts[0].Metadata.Runtime
	if observed.SchemaVersion != AttemptRuntimeSchemaVersion || observed.Host != "worker-actual" || observed.StartTime != 1700000100 || observed.EndTime != 0 {
		t.Fatalf("decoded runtime = %+v", observed)
	}
	// The requested placement and the optimistic controller stamp stay
	// untouched: the worker's hostname and clock are recorded only as
	// evidence, never projected onto control columns by this write.
	var host string
	var startTime int64
	if err := database.QueryRow(`SELECT host, start_time FROM job_attempts WHERE id = ?`, attemptID).Scan(&host, &startTime); err != nil {
		t.Fatal(err)
	}
	if host != "host-alpha" || startTime != 1700000000 {
		t.Fatalf("control columns changed: host=%q start_time=%d", host, startTime)
	}
}

func TestRecordAttemptRuntimeObservationPreservesUnrelatedAndUnknownMetadata(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = json_set(COALESCE(NULLIF(job_metadata, ''), '{}'),
		'$.future_field', 'retained', '$.resource', json('{"gpu_devices":"0"}')) WHERE id = ?`, attemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordAttemptRuntimeObservation(context.Background(), database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 100, EndTime: 200}); err != nil {
		t.Fatal(err)
	}
	var future, devices, client string
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.future_field'),
		json_extract(job_metadata, '$.resource.gpu_devices'),
		COALESCE(json_extract(job_metadata, '$.attributes.client'), '')
		FROM job_attempts WHERE id = ?`, attemptID).Scan(&future, &devices, &client); err != nil {
		t.Fatal(err)
	}
	if future != "retained" || devices != "0" || client != "preserved" {
		t.Fatalf("runtime write replaced unrelated metadata: future=%q devices=%q client=%q", future, devices, client)
	}
}

func TestRecordAttemptRuntimeObservationIsIdempotentAndCompletesRunningEvidence(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	ctx := context.Background()
	running := AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1700000100}
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID, running); err != nil {
		t.Fatal(err)
	}
	if changed, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID, running); err != nil || changed {
		t.Fatalf("identical running observation changed state: changed=%v err=%v", changed, err)
	}
	// The terminal observation carries the producer completion's end clock;
	// the exact producer start clock must survive it.
	if changed, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1700000100, EndTime: 1700000250}); err != nil || !changed {
		t.Fatalf("terminal observation: changed=%v err=%v", changed, err)
	}
	attempts, err := ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	observed := attempts[0].Metadata.Runtime
	want := AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1700000100, EndTime: 1700000250}
	if observed == nil || *observed != want {
		t.Fatalf("completion changed producer facts: %+v", observed)
	}
	if changed, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1700000100, EndTime: 1700000250}); err != nil || changed {
		t.Fatalf("settled observation changed state: changed=%v err=%v", changed, err)
	}
}

func TestRecordAttemptRuntimeObservationDiagnosesContradictionsAndMalformedRecords(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	ctx := context.Background()
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 100, EndTime: 200}); err != nil {
		t.Fatal(err)
	}
	before := storedRuntimeJSON(t, database, attemptID)
	for _, test := range []struct {
		name     string
		observed AttemptRuntimeObservation
	}{
		{"other worker host", AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-elsewhere", StartTime: 100}},
		{"moved start clock", AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 300}},
		{"moved end clock", AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", EndTime: 400}},
		{"unsupported schema", AttemptRuntimeObservation{SchemaVersion: 2, Host: "worker-actual"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID, test.observed); err == nil {
				t.Fatal("contradictory runtime evidence was accepted")
			}
		})
	}
	// The recorded evidence is intact after every refusal.
	if got := storedRuntimeJSON(t, database, attemptID); got != before {
		t.Fatalf("refusals altered recorded evidence: %s", got)
	}
	// A malformed stored record is diagnosed, not overwritten.
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = '{"runtime":"not-json","future":"retained"}' WHERE id = ?`, attemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual"}); err == nil {
		t.Fatal("malformed stored runtime record was accepted")
	}
	// An unsupported stored schema version is diagnosed, not relabeled.
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = json_set(job_metadata, '$.runtime', json('{"schema_version":9,"host":"x"}')) WHERE id = ?`, attemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "x"}); err == nil || !strings.Contains(err.Error(), "unsupported schema version") {
		t.Fatalf("stored foreign-schema record error = %v", err)
	}
}

func TestRecordAttemptRuntimeObservationRejectsEvidencelessInput(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	ctx := context.Background()
	// Wholly empty input is unobserved, not evidence.
	changed, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID, AttemptRuntimeObservation{})
	if err != nil || changed {
		t.Fatalf("empty observation recorded: changed=%v err=%v", changed, err)
	}
	if got := storedRuntimeJSON(t, database, attemptID); got != "" {
		t.Fatalf("empty observation wrote %s", got)
	}
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, StartTime: -5}); err == nil {
		t.Fatal("negative timestamp was accepted")
	}
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion}); err == nil {
		t.Fatal("version-only observation without evidence was accepted")
	}
	if got := storedRuntimeJSON(t, database, attemptID); got != "" {
		t.Fatalf("rejected input wrote %s", got)
	}
}

func TestAttemptRuntimeEvidenceDoesNotSurviveRetry(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	ctx := context.Background()
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 100, EndTime: 200}); err != nil {
		t.Fatal(err)
	}
	// A stale observation of the closed attempt must keep targeting exactly
	// that physical attempt, even after the job has a newer attempt.
	if err := RequeueByID(database, jobID); err != nil {
		t.Fatal(err)
	}
	newAttempt, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if newAttempt == 0 || newAttempt == attemptID {
		t.Fatalf("retry did not create a distinct physical attempt: %d", newAttempt)
	}
	if changed, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 100, EndTime: 200}); err != nil || changed {
		t.Fatalf("stale re-observation of the closed attempt: changed=%v err=%v", changed, err)
	}
	if got := storedRuntimeJSON(t, database, newAttempt); got != "" {
		t.Fatalf("retry attempt inherited runtime evidence: %s", got)
	}
	attempts, err := ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	for _, attempt := range attempts {
		if attempt.ID == attemptID && (attempt.Metadata == nil || attempt.Metadata.Runtime == nil || attempt.Metadata.Runtime.Host != "worker-actual") {
			t.Fatalf("closed attempt lost its own runtime evidence: %+v", attempt.Metadata)
		}
		if attempt.ID == newAttempt && attempt.Metadata != nil && attempt.Metadata.Runtime != nil {
			t.Fatalf("retry attempt carries runtime evidence: %+v", attempt.Metadata.Runtime)
		}
	}
	// The carried-forward retry metadata keeps unrelated submission facts but
	// no runtime namespace at all.
	var runtimeKey string
	if err := database.QueryRow(`SELECT COALESCE(json_extract(job_metadata, '$.runtime'), '') FROM job_attempts WHERE id = ?`, newAttempt).Scan(&runtimeKey); err != nil {
		t.Fatal(err)
	}
	if runtimeKey != "" {
		t.Fatalf("retry metadata created a runtime namespace: %q", runtimeKey)
	}
	var attributes string
	if err := database.QueryRow(`SELECT COALESCE(json_extract(job_metadata, '$.attributes.client'), '') FROM job_attempts WHERE id = ?`, newAttempt).Scan(&attributes); err != nil {
		t.Fatal(err)
	}
	if attributes != "preserved" {
		t.Fatalf("retry lost unrelated submission metadata: %q", attributes)
	}
}

func TestRecordAttemptRuntimeObservationRequiresExactAttemptRow(t *testing.T) {
	database := SetupTestDB(t)
	if _, err := RecordAttemptRuntimeObservation(context.Background(), database, 424242, 424242,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1}); err == nil {
		t.Fatal("runtime observation recorded against a missing attempt row")
	}
}

// TestRecordAttemptRuntimeObservationRejectsFirstContradictoryRecord covers
// the first-record clock contract: contradictory input is refused before any
// write, so a fresh attempt can never establish corrupt evidence. The
// merge-time check alone cannot provide this — there is no stored record to
// merge with yet — and a conflicting-host refusal is not clock coverage.
func TestRecordAttemptRuntimeObservationRejectsFirstContradictoryRecord(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	ctx := context.Background()
	for _, test := range []struct {
		name     string
		observed AttemptRuntimeObservation
		wantErr  string
	}{
		{"end before start", AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 300, EndTime: 200}, "ends before"},
		{"negative end", AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 100, EndTime: -1}, "negative runtime observation timestamp"},
		{"negative start", AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: -5, EndTime: 50}, "negative runtime observation timestamp"},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID, test.observed)
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("first contradictory record error = %v, want %q", err, test.wantErr)
			}
			if changed {
				t.Fatalf("refused first record reported a change")
			}
			if got := storedRuntimeJSON(t, database, attemptID); got != "" {
				t.Fatalf("refused first record wrote %s", got)
			}
		})
	}
	// The refusals leave unrelated metadata untouched as well.
	var client string
	if err := database.QueryRow(`SELECT COALESCE(json_extract(job_metadata, '$.attributes.client'), '')
		FROM job_attempts WHERE id = ?`, attemptID).Scan(&client); err != nil {
		t.Fatal(err)
	}
	if client != "preserved" {
		t.Fatalf("refused record disturbed unrelated metadata: %q", client)
	}
}

// TestRecordAttemptRuntimeObservationRefusesCorruptStoredObservation keeps a
// stored record that already contradicts itself from being completed or
// merged: its integrity is checked before any comparison, every observation
// against it is refused, and nothing is mutated — the corruption stays in
// place to be diagnosed.
func TestRecordAttemptRuntimeObservationRefusesCorruptStoredObservation(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	ctx := context.Background()
	const corrupt = `{"schema_version":1,"host":"worker-actual","start_time":1700000200,"end_time":1700000100}`
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = json_set(COALESCE(NULLIF(job_metadata, ''), '{}'),
		'$.runtime', json(?)) WHERE id = ?`, corrupt, attemptID); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name     string
		observed AttemptRuntimeObservation
	}{
		{"completion agreeing with the corrupt clocks", AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1700000200, EndTime: 1700000100}},
		{"plain running observation", AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1700000200}},
		{"contradicting completion", AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1700000200, EndTime: 1700000300}},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID, test.observed)
			if err == nil || !strings.Contains(err.Error(), "ends before") {
				t.Fatalf("corrupt stored observation error = %v, want end-before-start diagnosis", err)
			}
			if changed {
				t.Fatalf("observation against corrupt stored record reported a change")
			}
			if got := storedRuntimeJSON(t, database, attemptID); got != corrupt {
				t.Fatalf("corrupt stored evidence was mutated: %s", got)
			}
		})
	}

	// A negative stored clock is likewise diagnosed instead of merged.
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = json_set(job_metadata, '$.runtime',
		json('{"schema_version":1,"host":"worker-actual","start_time":-40,"end_time":10}')) WHERE id = ?`, attemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 1700000200}); err == nil || !strings.Contains(err.Error(), "negative") {
		t.Fatalf("negative stored clock error = %v, want a negative-clock diagnosis", err)
	}
	if got := storedRuntimeJSON(t, database, attemptID); !strings.Contains(got, `"start_time":-40`) {
		t.Fatalf("corrupt negative-clock evidence was mutated: %s", got)
	}
}

// TestRecordAttemptRuntimeObservationPreservesUnknownRuntimeMembers keeps a
// future member inside the stored runtime object — and sibling metadata
// beside it — across an ordinary running→completed update, while the known
// host and clocks still come only from validated producer evidence.
func TestRecordAttemptRuntimeObservationPreservesUnknownRuntimeMembers(t *testing.T) {
	database, jobID, attemptID := runtimeObservationFixture(t)
	ctx := context.Background()
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = json_set(COALESCE(NULLIF(job_metadata, ''), '{}'),
		'$.runtime', json('{"schema_version":1,"host":"worker-actual","start_time":100,"runner_boot_id":"boot-9"}'),
		'$.resource', json('{"peak_rss_kb":2048}')) WHERE id = ?`, attemptID); err != nil {
		t.Fatal(err)
	}
	// An observation identical to the stored evidence changes nothing even
	// though the stored object carries a member this schema does not define.
	running := AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 100}
	if changed, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID, running); err != nil || changed {
		t.Fatalf("identical observation over unknown member changed state: changed=%v err=%v", changed, err)
	}
	// The completion adds only the end clock; the unknown member and sibling
	// metadata survive it beside the validated schema-1 fields.
	if changed, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 100, EndTime: 200}); err != nil || !changed {
		t.Fatalf("completion over unknown member: changed=%v err=%v", changed, err)
	}
	var schemaVersion, start, end, peak int64
	var host, boot, client string
	if err := database.QueryRow(`SELECT
			json_extract(job_metadata, '$.runtime.schema_version'),
			json_extract(job_metadata, '$.runtime.host'),
			json_extract(job_metadata, '$.runtime.start_time'),
			json_extract(job_metadata, '$.runtime.end_time'),
			json_extract(job_metadata, '$.runtime.runner_boot_id'),
			json_extract(job_metadata, '$.resource.peak_rss_kb'),
			COALESCE(json_extract(job_metadata, '$.attributes.client'), '')
		FROM job_attempts WHERE id = ?`, attemptID).Scan(&schemaVersion, &host, &start, &end, &boot, &peak, &client); err != nil {
		t.Fatal(err)
	}
	if schemaVersion != AttemptRuntimeSchemaVersion || host != "worker-actual" || start != 100 || end != 200 {
		t.Fatalf("validated schema-1 fields were not completed: v=%d host=%q start=%d end=%d", schemaVersion, host, start, end)
	}
	if boot != "boot-9" || peak != 2048 || client != "preserved" {
		t.Fatalf("unknown runtime member or sibling metadata was lost: boot=%q peak=%d client=%q", boot, peak, client)
	}
	// The settled record is idempotent: nothing is rewritten or duplicated.
	if changed, err := RecordAttemptRuntimeObservation(ctx, database, jobID, attemptID,
		AttemptRuntimeObservation{SchemaVersion: AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: 100, EndTime: 200}); err != nil || changed {
		t.Fatalf("settled observation over unknown member changed state: changed=%v err=%v", changed, err)
	}
	attempts, err := ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(attempts) == 0 || attempts[0].ID != attemptID || attempts[0].Metadata == nil || attempts[0].Metadata.Runtime == nil {
		t.Fatalf("typed read lost runtime evidence: %+v", attempts)
	}
	observed := attempts[0].Metadata.Runtime
	if observed.SchemaVersion != AttemptRuntimeSchemaVersion || observed.Host != "worker-actual" ||
		observed.StartTime != 100 || observed.EndTime != 200 {
		t.Fatalf("typed decode of the settled record is wrong: %+v", observed)
	}
}
