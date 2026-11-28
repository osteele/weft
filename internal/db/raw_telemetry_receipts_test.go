package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataplane"
)

const (
	receiptDigestA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	receiptDigestB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func receiptAttempt(t *testing.T, database *sql.DB) (int64, int64) {
	t.Helper()
	jobID, err := RecordQueued(database, "host-alpha", "/tmp", "work", "receipt")
	if err != nil {
		t.Fatal(err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	runID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	return jobID, runID
}

// validReceipt is a semantically valid receipt: the canonical key for exactly
// this job, attempt and kind, a positive size and a lower-case hex digest.
func validReceipt(t *testing.T, jobID, runID int64, kind, digest string) RawTelemetryObject {
	t.Helper()
	key, err := RawTelemetryKey(kind, jobID, runID)
	if err != nil {
		t.Fatal(err)
	}
	return RawTelemetryObject{JobID: jobID, AttemptID: runID, Kind: kind, R2Key: key, SizeBytes: 10, SHA256: digest, ETag: "etag"}
}

// pruneInOwnTx runs the prune entry point alone in a write transaction, as
// a finalization unit would after proving coverage.
func pruneInOwnTx(database *sql.DB, runID int64, kind string) error {
	return RunWriteTxContext(context.Background(), database, "prune raw telemetry rows", func(tx *sql.Tx) error {
		return PruneRawTelemetryRowsTx(tx, runID, kind)
	})
}

func insertLegacyRawObject(t *testing.T, database *sql.DB, jobID, runID int64, kind, storedPath, digest string) {
	t.Helper()
	now := time.Now().Unix()
	if _, err := database.Exec(`INSERT INTO job_timeseries_raw_objects
		(job_id, attempt_id, kind, r2_key, stored_path, size_bytes, sha256, confirmed_at, created_at)
		VALUES (?, ?, ?, '', ?, 10, ?, ?, ?)`, jobID, runID, kind, storedPath, digest, now, now); err != nil {
		t.Fatal(err)
	}
}

func TestBindRawTelemetryReceiptRefusesUnverifiedReceipts(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID := receiptAttempt(t, database)
	key := dataplane.JobAttemptRawTelemetry(jobID, runID)
	for name, obj := range map[string]RawTelemetryObject{
		"local write only":     {JobID: jobID, AttemptID: runID, Kind: TelemetryRawKind, StoredPath: "system/telemetry/sha256/" + receiptDigestA, SizeBytes: 10, SHA256: receiptDigestA},
		"no digest":            {JobID: jobID, AttemptID: runID, Kind: TelemetryRawKind, R2Key: key, SizeBytes: 10},
		"no size":              {JobID: jobID, AttemptID: runID, Kind: TelemetryRawKind, R2Key: key, SHA256: receiptDigestA},
		"upper-case digest":    {JobID: jobID, AttemptID: runID, Kind: TelemetryRawKind, R2Key: key, SizeBytes: 10, SHA256: strings.ToUpper(receiptDigestA)},
		"non-hex 64-char text": {JobID: jobID, AttemptID: runID, Kind: TelemetryRawKind, R2Key: key, SizeBytes: 10, SHA256: strings.Repeat("z", 64)},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := BindRawTelemetryReceipt(context.Background(), database, obj); !errors.Is(err, ErrRawTelemetryReceiptRequired) {
				t.Fatalf("bind = %v, want receipt required", err)
			}
		})
	}
	if obj, err := GetRawTelemetryObject(database, runID, TelemetryRawKind); err != nil || obj != nil {
		t.Fatalf("unverified receipt was recorded: %+v, %v", obj, err)
	}
}

// A well-formed digest and size bound to any key other than the attempt's
// own canonical key for that kind is a forgery and never becomes custody.
func TestBindRawTelemetryReceiptRefusesForeignKeys(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID := receiptAttempt(t, database)
	otherJob, otherRun := receiptAttempt(t, database)
	for name, key := range map[string]string{
		"arbitrary key":   "jobs/x/runs/y/telemetry/resource.jsonl",
		"another kind":    dataplane.JobAttemptRawTimeseries(jobID, runID),
		"another attempt": dataplane.JobAttemptRawTelemetry(jobID, otherRun),
		"another job":     dataplane.JobAttemptRawTelemetry(otherJob, runID),
		"results bundle":  dataplane.JobAttemptResultsPrefix(jobID, runID) + "telemetry.jsonl",
	} {
		t.Run(name, func(t *testing.T) {
			forged := validReceipt(t, jobID, runID, TelemetryRawKind, receiptDigestA)
			forged.R2Key = key
			if _, err := BindRawTelemetryReceipt(context.Background(), database, forged); !errors.Is(err, ErrRawTelemetryIdentityConflict) {
				t.Fatalf("bind %s = %v, want identity conflict", key, err)
			}
		})
	}
	unknownKind := validReceipt(t, jobID, runID, TelemetryRawKind, receiptDigestA)
	unknownKind.Kind = "telemetry-v2"
	if _, err := BindRawTelemetryReceipt(context.Background(), database, unknownKind); !errors.Is(err, ErrRawTelemetryIdentityConflict) {
		t.Fatalf("bind unknown kind = %v", err)
	}
	if obj, err := GetRawTelemetryObject(database, runID, TelemetryRawKind); err != nil || obj != nil {
		t.Fatalf("forged receipt was recorded: %+v, %v", obj, err)
	}
}

func TestBindRawTelemetryReceiptPreservesRunIdentityAndDigest(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID := receiptAttempt(t, database)
	otherJob, _ := receiptAttempt(t, database)
	receipt := validReceipt(t, jobID, runID, TimeseriesRawKind, receiptDigestA)

	wrongOwner := receipt
	wrongOwner.JobID = otherJob
	wrongOwner.R2Key = dataplane.JobAttemptRawTimeseries(otherJob, runID)
	if _, err := BindRawTelemetryReceipt(context.Background(), database, wrongOwner); !errors.Is(err, ErrRawTelemetryIdentityConflict) {
		t.Fatalf("bind another job's attempt = %v", err)
	}
	if _, err := BindRawTelemetryReceipt(context.Background(), database, receipt); err != nil {
		t.Fatal(err)
	}
	if _, err := BindRawTelemetryReceipt(context.Background(), database, receipt); err != nil {
		t.Fatalf("idempotent rebind: %v", err)
	}
	rebound := receipt
	rebound.SHA256 = receiptDigestB
	if _, err := BindRawTelemetryReceipt(context.Background(), database, rebound); !errors.Is(err, ErrRawTelemetryIdentityConflict) {
		t.Fatalf("rebind to other bytes = %v", err)
	}
	got, err := GetRawTelemetryObject(database, runID, TimeseriesRawKind)
	if err != nil || got == nil || got.SHA256 != receiptDigestA || !got.Durable() {
		t.Fatalf("receipt after rejected rebind = %+v, %v", got, err)
	}
}

func TestRawTelemetryRowsArePrunedOnlyWithDurableReceipt(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID := receiptAttempt(t, database)
	if err := InsertTimeseries(database, jobID, []TimeseriesSample{{Ts: 1}, {Ts: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := pruneInOwnTx(database, runID, TimeseriesRawKind); !errors.Is(err, ErrRawTelemetryReceiptRequired) {
		t.Fatalf("prune without receipt = %v", err)
	}
	// A legacy local-only archive is not durable either.
	insertLegacyRawObject(t, database, jobID, runID, TimeseriesRawKind, "system/timeseries/sha256/"+receiptDigestA, receiptDigestA)
	if err := pruneInOwnTx(database, runID, TimeseriesRawKind); !errors.Is(err, ErrRawTelemetryReceiptRequired) {
		t.Fatalf("prune with a local-only archive = %v", err)
	}
	if rows, err := GetTimeseriesByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("rows after refused prune = %v, %v", rows, err)
	}
	released, err := BindRawTelemetryReceipt(context.Background(), database, validReceipt(t, jobID, runID, TimeseriesRawKind, receiptDigestA))
	if err != nil || released != "system/timeseries/sha256/"+receiptDigestA {
		t.Fatalf("bind over legacy row = %q, %v", released, err)
	}
	if err := pruneInOwnTx(database, runID, TimeseriesRawKind); err != nil {
		t.Fatalf("prune with durable receipt: %v", err)
	}
	if rows, err := GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("rows after durable prune = %v, %v", rows, err)
	}
}

func TestSnapshotCustodyAllowsCacheEvictionWithoutSealingProducerStream(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID := receiptAttempt(t, database)
	if err := InsertTimeseries(database, jobID, []TimeseriesSample{{Ts: 1}, {Ts: 2}}); err != nil {
		t.Fatal(err)
	}
	receipt := validReceipt(t, jobID, runID, TimeseriesRawKind, receiptDigestA)
	key, err := RawTelemetrySnapshotKey(receipt.Kind, jobID, runID, receipt.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	receipt.R2Key = key
	if !receipt.Durable() || receipt.Complete() {
		t.Fatal("fixture must identify recoverable bytes without complete-stream authority")
	}
	if _, err := BindRawTelemetryReceipt(context.Background(), database, receipt); err != nil {
		t.Fatal(err)
	}
	if err := pruneInOwnTx(database, runID, receipt.Kind); err != nil {
		t.Fatalf("verified snapshot did not allow covered cache rows to be evicted: %v", err)
	}
	if rows, err := GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("R2-backed cache rows survived eviction: %+v, %v", rows, err)
	}
	recorded, err := GetRawTelemetryObject(database, runID, receipt.Kind)
	if err != nil || recorded == nil || !recorded.Durable() || recorded.Complete() {
		t.Fatalf("cache eviction changed source-completion authority: %+v, %v", recorded, err)
	}
}

// Rows written by older code paths (or edited by hand) are not trusted at the
// destruction boundary: the prune transaction re-checks the same digest, key
// and attempt-owner rules as BindRawTelemetryReceipt.
func TestPruneRefusesRegistryRowsThatAreNotCanonicalReceipts(t *testing.T) {
	for name, forge := range map[string]func(jobID, runID, otherJob int64) (string, []any){
		"arbitrary key": func(jobID, runID, _ int64) (string, []any) {
			return `UPDATE job_timeseries_raw_objects SET r2_key = ? WHERE attempt_id = ?`, []any{"elsewhere/timeseries.jsonl", runID}
		},
		"another kind's key": func(jobID, runID, _ int64) (string, []any) {
			return `UPDATE job_timeseries_raw_objects SET r2_key = ? WHERE attempt_id = ?`, []any{dataplane.JobAttemptRawTelemetry(jobID, runID), runID}
		},
		"upper-case digest": func(_, runID, _ int64) (string, []any) {
			return `UPDATE job_timeseries_raw_objects SET sha256 = ? WHERE attempt_id = ?`, []any{strings.ToUpper(receiptDigestA), runID}
		},
		"malformed digest": func(_, runID, _ int64) (string, []any) {
			return `UPDATE job_timeseries_raw_objects SET sha256 = ? WHERE attempt_id = ?`, []any{strings.Repeat("g", 64), runID}
		},
		"row owned by another job": func(_, runID, otherJob int64) (string, []any) {
			return `UPDATE job_timeseries_raw_objects SET job_id = ?, r2_key = ? WHERE attempt_id = ?`,
				[]any{otherJob, dataplane.JobAttemptRawTimeseries(otherJob, runID), runID}
		},
	} {
		t.Run(name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, runID := receiptAttempt(t, database)
			otherJob, _ := receiptAttempt(t, database)
			if err := InsertTimeseries(database, jobID, []TimeseriesSample{{Ts: 1}, {Ts: 2}}); err != nil {
				t.Fatal(err)
			}
			if _, err := BindRawTelemetryReceipt(context.Background(), database, validReceipt(t, jobID, runID, TimeseriesRawKind, receiptDigestA)); err != nil {
				t.Fatal(err)
			}
			statement, args := forge(jobID, runID, otherJob)
			if _, err := database.Exec(statement, args...); err != nil {
				t.Fatal(err)
			}
			if err := pruneInOwnTx(database, runID, TimeseriesRawKind); !errors.Is(err, ErrRawTelemetryReceiptRequired) {
				t.Fatalf("prune with forged registry row = %v", err)
			}
			if rows, err := GetTimeseriesByRun(database, runID); err != nil || len(rows) != 2 {
				t.Fatalf("rows after forged receipt = %v, %v", rows, err)
			}
		})
	}
}

func TestBindReleasesSharedLegacyBlobOnlyAfterLastReference(t *testing.T) {
	database := SetupTestDB(t)
	firstJob, firstRun := receiptAttempt(t, database)
	secondJob, secondRun := receiptAttempt(t, database)
	shared := "system/telemetry/sha256/" + receiptDigestA
	insertLegacyRawObject(t, database, firstJob, firstRun, TelemetryRawKind, shared, receiptDigestA)
	insertLegacyRawObject(t, database, secondJob, secondRun, TelemetryRawKind, shared, receiptDigestA)

	released, err := BindRawTelemetryReceipt(context.Background(), database, validReceipt(t, firstJob, firstRun, TelemetryRawKind, receiptDigestA))
	if err != nil || released != "" {
		t.Fatalf("first bind released %q, %v; another row still needs the blob", released, err)
	}
	if holder, err := GetRawTelemetryObject(database, firstRun, TelemetryRawKind); err != nil || holder == nil ||
		!holder.Durable() || holder.StoredPath != shared {
		t.Fatalf("first holder lost its pending release reference: %+v, %v", holder, err)
	}
	summary, err := SummarizeLocalRawTelemetryObjects(database, 0)
	if err != nil || summary.PendingObjects != 1 {
		t.Fatalf("pending local objects = %+v, %v", summary, err)
	}
	released, err = BindRawTelemetryReceipt(context.Background(), database, validReceipt(t, secondJob, secondRun, TelemetryRawKind, receiptDigestA))
	if err != nil || released != shared {
		t.Fatalf("last bind released %q, %v", released, err)
	}
	// The caller removes the file after the commit, then acknowledges the
	// removal; the acknowledgment clears every row still naming the blob.
	if err := AcknowledgeRawTelemetryLocalRelease(context.Background(), database, released); err != nil {
		t.Fatalf("acknowledge shared blob release: %v", err)
	}
	local, err := ListLocalRawTelemetryObjects(database, 0, 0)
	if err != nil || len(local) != 0 {
		t.Fatalf("local objects after banking = %+v, %v", local, err)
	}
}

// R2 custody and complete-source pruning have distinct SQL guards. The CTEs
// shadow the real tables so both production expressions are checked against
// their Go contracts, including identities rejected by schema constraints.
func TestRawTelemetryCustodySQLMatchesGoContract(t *testing.T) {
	database := SetupTestDB(t)
	stmt, err := database.Prepare(`
		WITH job_timeseries_raw_objects(job_id, attempt_id, kind, r2_key, size_bytes, sha256) AS (VALUES (?, ?, ?, ?, ?, ?)),
		     job_attempts(id, job_id) AS (VALUES (?, ?))
		SELECT CASE WHEN ` + rawTelemetryDurableSQL + ` THEN 1 ELSE 0 END,
		       CASE WHEN ` + RawTelemetryCompleteSQL + ` THEN 1 ELSE 0 END
		FROM job_timeseries_raw_objects`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	sqlDurable := func(obj RawTelemetryObject, digest sql.NullString, ownerJob int64) bool {
		t.Helper()
		var got, complete int
		if err := stmt.QueryRow(obj.JobID, obj.AttemptID, obj.Kind, obj.R2Key, obj.SizeBytes, digest,
			obj.AttemptID, ownerJob).Scan(&got, &complete); err != nil {
			t.Fatal(err)
		}
		if want := obj.Complete() && ownerJob == obj.JobID; (complete == 1) != want {
			t.Fatalf("complete SQL = %v, Go contract = %v for %+v (sha256 valid=%v, owner=%d)",
				complete == 1, want, obj, digest.Valid, ownerJob)
		}
		return got == 1
	}

	kinds := []string{TimeseriesRawKind, TelemetryRawKind, HostTelemetryRawKind,
		strings.ToUpper(TimeseriesRawKind), TelemetryRawKind + "-v2", ""}
	digests := []sql.NullString{
		{String: receiptDigestA, Valid: true},
		{String: strings.ToUpper(receiptDigestA), Valid: true},
		{String: strings.Repeat("g", 64), Valid: true},
		{String: receiptDigestA[:63], Valid: true},
		{},
	}
	accepted := 0
	for _, kind := range kinds {
		for _, jobID := range []int64{7, 0, -7} {
			for _, runID := range []int64{9, 0, -9} {
				keys := []string{
					dataplane.JobAttemptRawTimeseries(jobID, runID),
					dataplane.JobAttemptRawTelemetry(jobID, runID),
					dataplane.JobAttemptRawHostTelemetry(jobID, runID),
					dataplane.JobAttemptRawTimeseries(jobID, runID) + ".snapshots/" + receiptDigestA,
					dataplane.JobAttemptRawTelemetry(jobID, runID) + ".snapshots/" + receiptDigestA,
					dataplane.JobAttemptRawHostTelemetry(jobID, runID) + ".snapshots/" + receiptDigestA,
					dataplane.JobAttemptRawTimeseries(jobID, runID) + ".snapshots/" + receiptDigestB,
					dataplane.JobAttemptRawTelemetry(jobID, runID) + ".snapshots/" + receiptDigestA + "/extra",
					// The run-scoped layout spelled out even where the
					// dataplane would not produce it (non-positive runs).
					fmt.Sprintf("jobs/%d/runs/%d/telemetry/timeseries.jsonl", jobID, runID),
					fmt.Sprintf("jobs/%d/runs/%d/telemetry/resource.jsonl", jobID, runID),
					"",
				}
				for _, key := range keys {
					for _, size := range []int64{10, 0} {
						for _, digest := range digests {
							for _, owned := range []bool{true, false} {
								ownerJob := jobID
								if !owned {
									ownerJob = jobID + 1
								}
								obj := RawTelemetryObject{JobID: jobID, AttemptID: runID, Kind: kind,
									R2Key: key, SizeBytes: size, SHA256: digest.String}
								want := obj.Durable() && owned
								if got := sqlDurable(obj, digest, ownerJob); got != want {
									t.Fatalf("durable SQL = %v, Go contract = %v for %+v (sha256 valid=%v, owned=%v)",
										got, want, obj, digest.Valid, owned)
								}
								if want {
									accepted++
								}
							}
						}
					}
				}
			}
		}
	}
	if accepted < 3 {
		t.Fatalf("only %d durable rows in the matrix; every kind must have an accepted case", accepted)
	}

	// Non-positive identities cannot be receipts even when an attempt row
	// would own the fabricated key.
	for _, ids := range [][2]int64{{0, 9}, {7, 0}, {-7, 9}, {7, -9}} {
		forged := RawTelemetryObject{JobID: ids[0], AttemptID: ids[1], Kind: TimeseriesRawKind,
			R2Key:     fmt.Sprintf("jobs/%d/runs/%d/telemetry/timeseries.jsonl", ids[0], ids[1]),
			SizeBytes: 10, SHA256: receiptDigestA}
		if sqlDurable(forged, sql.NullString{String: receiptDigestA, Valid: true}, ids[0]) {
			t.Fatalf("durable SQL accepted non-positive IDs: %+v", forged)
		}
	}
}

// The tx-scoped bind and prune compose with the caller's transaction: a
// failure after both leaves the receipt, the legacy local reference and the
// rows exactly as they were; a commit makes all of them visible together.
func TestReceiptBindAndPruneCommitOrRollBackWithCallerTransaction(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID := receiptAttempt(t, database)
	if err := InsertTimeseries(database, jobID, []TimeseriesSample{{Ts: 1}, {Ts: 2}}); err != nil {
		t.Fatal(err)
	}
	legacy := "system/timeseries/sha256/" + receiptDigestA
	insertLegacyRawObject(t, database, jobID, runID, TimeseriesRawKind, legacy, receiptDigestA)
	// ROLLBACK is defined only with a journal; production databases use WAL.
	UseWALWriterForTest(t, database)
	receipt := validReceipt(t, jobID, runID, TimeseriesRawKind, receiptDigestA)

	errAbort := errors.New("caller failed after pruning")
	err := RunWriteTxContext(context.Background(), database, "aborted finalization", func(tx *sql.Tx) error {
		released, err := BindRawTelemetryReceiptTx(tx, receipt)
		if err != nil {
			return err
		}
		if released != legacy {
			return fmt.Errorf("bind reported %q as releasable, want %q", released, legacy)
		}
		if err := PruneRawTelemetryRowsTx(tx, runID, TimeseriesRawKind); err != nil {
			return err
		}
		rows, err := GetTimeseriesByRun(tx, runID)
		if err != nil {
			return err
		}
		if len(rows) != 0 {
			return fmt.Errorf("prune in the binding transaction left %d rows", len(rows))
		}
		return errAbort
	})
	if !errors.Is(err, errAbort) {
		t.Fatalf("aborted unit = %v, want the caller's error", err)
	}
	if rows, err := GetTimeseriesByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("rows after rollback = %+v, %v", rows, err)
	}
	if obj, err := GetRawTelemetryObject(database, runID, TimeseriesRawKind); err != nil || obj == nil ||
		obj.R2Key != "" || obj.StoredPath != legacy || obj.SHA256 != receiptDigestA || obj.Durable() {
		t.Fatalf("registry row after rollback = %+v, %v", obj, err)
	}

	var released string
	err = RunWriteTxContext(context.Background(), database, "committed finalization", func(tx *sql.Tx) error {
		var err error
		if released, err = BindRawTelemetryReceiptTx(tx, receipt); err != nil {
			return err
		}
		return PruneRawTelemetryRowsTx(tx, runID, TimeseriesRawKind)
	})
	if err != nil || released != legacy {
		t.Fatalf("committed unit released %q, %v", released, err)
	}
	// The commit keeps the superseded path recorded until its removal is
	// acknowledged, so a failed release cannot forget the file.
	if obj, err := GetRawTelemetryObject(database, runID, TimeseriesRawKind); err != nil || obj == nil ||
		!obj.Durable() || obj.StoredPath != legacy {
		t.Fatalf("committed registry row after release failure = %+v, %v", obj, err)
	}
	if err := AcknowledgeRawTelemetryLocalRelease(context.Background(), database, released); err != nil {
		t.Fatalf("acknowledge release: %v", err)
	}
	if rows, err := GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("rows after commit = %+v, %v", rows, err)
	}
	if obj, err := GetRawTelemetryObject(database, runID, TimeseriesRawKind); err != nil || obj == nil ||
		!obj.Durable() || obj.StoredPath != "" {
		t.Fatalf("registry row after commit = %+v, %v", obj, err)
	}
	if err := pruneInOwnTx(database, runID, TimeseriesRawKind+"-v2"); err == nil {
		t.Fatal("prune accepted an unknown kind")
	}
}

// The standalone bind waits out a real competing writer and then commits its
// whole read/check/write unit.
func TestBindRawTelemetryReceiptRetriesWholeUnitAfterWriterContention(t *testing.T) {
	database := SetupTestDB(t)
	jobID, runID := receiptAttempt(t, database)
	legacy := "system/telemetry/sha256/" + receiptDigestA
	insertLegacyRawObject(t, database, jobID, runID, TelemetryRawKind, legacy, receiptDigestA)
	receipt := validReceipt(t, jobID, runID, TelemetryRawKind, receiptDigestA)
	var released string
	err := writeAfterSQLiteContention(t, database, func(contended *sql.DB) error {
		var err error
		released, err = BindRawTelemetryReceipt(context.Background(), contended, receipt)
		return err
	})
	if err != nil || released != legacy {
		t.Fatalf("bind after contention released %q, %v", released, err)
	}
	if obj, err := GetRawTelemetryObject(database, runID, TelemetryRawKind); err != nil || obj == nil ||
		!obj.Durable() || obj.StoredPath != legacy {
		t.Fatalf("receipt after contention forgot the pending release = %+v, %v", obj, err)
	}
	if err := AcknowledgeRawTelemetryLocalRelease(context.Background(), database, released); err != nil {
		t.Fatalf("acknowledge release after contention: %v", err)
	}
	if obj, err := GetRawTelemetryObject(database, runID, TelemetryRawKind); err != nil || obj == nil ||
		!obj.Durable() || obj.StoredPath != "" {
		t.Fatalf("receipt after acknowledgment = %+v, %v", obj, err)
	}
}
