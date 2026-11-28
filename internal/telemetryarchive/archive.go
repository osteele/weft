// Package telemetryarchive moves terminal raw telemetry out of operational
// SQLite into R2 while retaining verified object receipts and compact
// summaries. R2 is the durable copy; the client keeps raw bytes only in its
// relational rows until a receipt is bound, and afterwards only in a
// disposable OS cache.
//
// Raw input is always a seekable reader. Decode* reads it once, hashing the
// exact bytes it decodes; Publish* verifies that the same source still holds
// those bytes before uploading it; Finalize* binds a receipt only when it
// describes exactly the decoded bytes. No stage summarizes one version of a
// stream and publishes another.
package telemetryarchive

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"slices"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
)

// ErrLocalReleaseFailed reports that a receipt was bound and relational rows
// were pruned, but a superseded legacy local blob could not be removed. The
// telemetry is durable; the named file is merely left behind.
var ErrLocalReleaseFailed = errors.New("superseded local telemetry blob was not released")

func EncodeTimeseries(samples []db.TimeseriesSample) ([]byte, error) {
	return encodeJSONL(samples)
}

func EncodeRich(samples []db.TelemetrySample) ([]byte, error) {
	return encodeJSONL(samples)
}

func EncodeHost(samples []hosttelemetry.Sample) ([]byte, error) {
	return encodeJSONL(samples)
}

func encodeJSONL[T any](values []T) ([]byte, error) {
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	for _, value := range values {
		if err := enc.Encode(value); err != nil {
			return nil, err
		}
	}
	return out.Bytes(), nil
}

// source is a seekable raw stream and the identity (size and SHA-256) of
// exactly the bytes its samples were decoded from.
type source struct {
	r        io.ReadSeeker
	identity Expectation
}

// Reader is the stream's seekable source. Publish re-verifies it against
// Identity before uploading.
func (s source) Reader() io.ReadSeeker { return s.r }

// Identity is the size and SHA-256 of exactly the bytes the samples were
// decoded from.
func (s source) Identity() Expectation { return s.identity }

func (s source) require(kind string, runID int64, samples int) error {
	if s.r == nil || s.identity.SHA256 == "" || runID <= 0 {
		return fmt.Errorf("%s archive requires a run and a decoded raw source", kind)
	}
	if samples == 0 {
		return fmt.Errorf("%s archive contains no samples", kind)
	}
	return nil
}

// TimeseriesStream is one decoded basic timeseries source.
type TimeseriesStream struct {
	source
	Samples []db.TimeseriesSample
}

// RichStream is one decoded rich process/GPU telemetry source.
type RichStream struct {
	source
	Samples []db.TelemetrySample
}

// HostStream is one decoded host-observation source.
type HostStream struct {
	source
	Samples []hosttelemetry.Sample
}

// DecodeTimeseries decodes a complete timeseries stream from src in one
// pass. Every record must decode; the stream is refused otherwise. The
// returned stream keeps src, which must stay open until publication and
// finalization are done.
func DecodeTimeseries(src io.ReadSeeker) (*TimeseriesStream, error) {
	var samples []db.TimeseriesSample
	identity, err := decodeIdentified(src, func(r io.Reader) (err error) {
		samples, err = db.ParseTimeseriesJSONL(r, math.MinInt64, "", db.JSONLComplete)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("decode raw timeseries: %w", err)
	}
	return &TimeseriesStream{source: source{r: src, identity: identity}, Samples: samples}, nil
}

// DecodeRich is DecodeTimeseries for rich process/GPU telemetry.
func DecodeRich(src io.ReadSeeker) (*RichStream, error) {
	var samples []db.TelemetrySample
	identity, err := decodeIdentified(src, func(r io.Reader) (err error) {
		samples, err = db.ParseTelemetrySamplesJSONL(r, math.MinInt64, db.JSONLComplete)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("decode raw rich telemetry: %w", err)
	}
	return &RichStream{source: source{r: src, identity: identity}, Samples: samples}, nil
}

// DecodeHost is DecodeTimeseries for host observations.
func DecodeHost(src io.ReadSeeker) (*HostStream, error) {
	var samples []hosttelemetry.Sample
	identity, err := decodeIdentified(src, func(r io.Reader) (err error) {
		samples, err = hosttelemetry.ParseJSONL(r)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("decode raw host telemetry: %w", err)
	}
	return &HostStream{source: source{r: src, identity: identity}, Samples: samples}, nil
}

// decodeIdentified rewinds src and runs decode over a reader that hashes
// every byte decode consumes. decode must read to EOF on success. The
// identity is the digest of those bytes and their size, which must equal
// src's position afterwards: decoding and identity describe the same bytes.
func decodeIdentified(src io.ReadSeeker, decode func(io.Reader) error) (Expectation, error) {
	if src == nil {
		return Expectation{}, fmt.Errorf("no raw telemetry source")
	}
	if _, err := src.Seek(0, io.SeekStart); err != nil {
		return Expectation{}, fmt.Errorf("rewind raw telemetry source: %w", err)
	}
	digest := &countingHash{h: sha256.New()}
	tee := io.TeeReader(src, digest)
	if err := decode(tee); err != nil {
		return Expectation{}, err
	}
	// Bytes after the decoder stopped would not be described by its values.
	if extra, err := io.Copy(io.Discard, tee); err != nil {
		return Expectation{}, fmt.Errorf("read raw telemetry source: %w", err)
	} else if extra > 0 {
		return Expectation{}, fmt.Errorf("%w: decoding stopped %d bytes before the end of the source", ErrSourceMismatch, extra)
	}
	end, err := src.Seek(0, io.SeekCurrent)
	if err != nil {
		return Expectation{}, fmt.Errorf("locate end of raw telemetry source: %w", err)
	}
	if end != digest.n {
		return Expectation{}, fmt.Errorf("%w: source ends at byte %d but %d bytes were decoded", ErrSourceMismatch, end, digest.n)
	}
	return Expectation{Size: end, SHA256: hex.EncodeToString(digest.h.Sum(nil))}, nil
}

type countingHash struct {
	h hash.Hash
	n int64
}

func (c *countingHash) Write(p []byte) (int, error) {
	c.h.Write(p)
	c.n += int64(len(p))
	return len(p), nil
}

// checkReceipt proves that receipt describes exactly the decoded bytes for
// this attempt and kind at its canonical or content-addressed snapshot key.
// A snapshot's byte custody does not imply producer completeness.
func checkReceipt(receipt Receipt, jobID, runID int64, kind string, decoded Expectation) error {
	key, err := CanonicalKey(kind, jobID, runID)
	if err != nil {
		return err
	}
	validKey := receipt.Key == key
	if !validKey {
		snapshotKey, snapshotErr := db.RawTelemetrySnapshotKey(kind, jobID, runID, decoded.SHA256)
		validKey = snapshotErr == nil && receipt.Key == snapshotKey
	}
	if receipt.JobID != jobID || receipt.AttemptID != runID || receipt.Kind != kind || !validKey {
		return fmt.Errorf("%w: receipt for job %d attempt %d %s at %q does not describe job %d attempt %d %s at %q",
			db.ErrRawTelemetryIdentityConflict, receipt.JobID, receipt.AttemptID, receipt.Kind, receipt.Key, jobID, runID, kind, key)
	}
	if receipt.Size != decoded.Size || receipt.SHA256 != decoded.SHA256 {
		return fmt.Errorf("%w: receipt records %d bytes sha256 %s, decoded bytes are %d bytes sha256 %s",
			db.ErrRawTelemetryIdentityConflict, receipt.Size, receipt.SHA256, decoded.Size, decoded.SHA256)
	}
	return nil
}

// coverRows proves that every relational row about to be pruned is a
// value-equal sample of the stream the receipt describes. The stream may hold
// samples the rows lack (rows can trail the producer), never the reverse:
// a row the stream does not contain would be destroyed without a durable copy.
// Each stream sample covers at most one row.
func coverRows[T any](rows, stream []T, ts func(T) int64, equal func(a, b T) bool) error {
	byTS := make(map[int64][]int, len(stream))
	for i, sample := range stream {
		byTS[ts(sample)] = append(byTS[ts(sample)], i)
	}
	for _, row := range rows {
		candidates := byTS[ts(row)]
		matched := slices.IndexFunc(candidates, func(i int) bool { return equal(row, stream[i]) })
		if matched < 0 {
			return fmt.Errorf("%w: relational sample at timestamp %d is not in the archived stream", ErrRowsNotCovered, ts(row))
		}
		byTS[ts(row)] = slices.Delete(candidates, matched, matched+1)
	}
	return nil
}

// receiptObject is the registry row that binds receipt.
func receiptObject(receipt Receipt, schemaVersion int) db.RawTelemetryObject {
	return db.RawTelemetryObject{
		JobID: receipt.JobID, AttemptID: receipt.AttemptID, Kind: receipt.Kind,
		R2Key: receipt.Key, SizeBytes: receipt.Size, SHA256: receipt.SHA256,
		ETag: receipt.ETag, SchemaVersion: schemaVersion,
	}
}

// bindReceipt records the receipt in its own write transaction and returns
// the stored path of any legacy local blob it superseded. It is for callers
// with no relational rows to cover (banking a legacy blob); finalization binds
// inside finalizeAtomically instead.
func bindReceipt(ctx context.Context, database *sql.DB, receipt Receipt, schemaVersion int, baseline *receiptBaseline) (string, error) {
	var released string
	err := db.RunWriteTxContext(ctx, database, "bind raw telemetry receipt", func(tx *sql.Tx) error {
		released = ""
		if err := baseline.check(tx, receipt); err != nil {
			return err
		}
		path, err := db.BindRawTelemetryReceiptTx(tx, receiptObject(receipt, schemaVersion))
		released = path
		return err
	})
	return released, err
}

// releaseLocal removes a superseded legacy local blob whose custody moved to
// R2, then acknowledges the removal so the exact pending-release reference is
// cleared. A failed removal returns ErrLocalReleaseFailed with the path still
// recorded in SQLite, so the next archive pass rediscovers and retries it; the
// original error is never suppressed. Removing an already absent blob is
// idempotent success. A failed acknowledgment reports that the file was
// removed but its recorded reference remains, which a rerun clears.
func releaseLocal(ctx context.Context, database *sql.DB, storedPath string) error {
	if storedPath == "" {
		return nil
	}
	if err := artifacts.RemoveSystemBlob(storedPath); err != nil {
		return fmt.Errorf("%w: %s: %v", ErrLocalReleaseFailed, storedPath, err)
	}
	if err := db.AcknowledgeRawTelemetryLocalRelease(ctx, database, storedPath); err != nil {
		return fmt.Errorf("%w: %s was removed but its pending reference remains (rerun to clear it): %w",
			ErrLocalReleaseFailed, storedPath, err)
	}
	return nil
}

// finalizeAtomically commits one finalization unit in a single SQLite write
// transaction:
//
//  1. verify reads the attempt's relational rows (and any other mutable
//     state it depends on) through tx, proves them covered by the receipted
//     bytes, and writes or checks the retained summary/rollup through tx;
//  2. the receipt is bound through tx (attempt ownership, canonical key, and
//     immutability of an already recorded digest);
//  3. the attempt's relational raw rows of receipt.Kind are pruned through
//     tx, which re-checks the durable receipt it just bound.
//
// Any non-BUSY error rolls the whole unit back, leaving the previous summary,
// receipt, rows and legacy local reference exactly as they were. SQLITE_BUSY
// reruns the whole unit (verify included) on fresh reads until it commits,
// fails otherwise, or ctx ends; there is no other time bound. verify must
// therefore derive every decision from tx and use nothing but tx for SQL. No
// network or file work happens while the transaction is open: the superseded
// legacy blob, if any, is released only after the commit, and its recorded
// path is cleared only after that removal succeeds. A failed release returns
// ErrLocalReleaseFailed with the exact path still recorded, so a later
// archival pass rediscovers and retries it.
func finalizeAtomically(ctx context.Context, database *sql.DB, receipt Receipt, schemaVersion int, baseline *receiptBaseline, verify func(tx *sql.Tx) error) error {
	op := fmt.Sprintf("finalize raw %s telemetry for job %d attempt %d", receipt.Kind, receipt.JobID, receipt.AttemptID)
	obj := receiptObject(receipt, schemaVersion)
	var released string
	err := db.RunWriteTxContext(ctx, database, op, func(tx *sql.Tx) error {
		released = ""
		if err := baseline.check(tx, receipt); err != nil {
			return err
		}
		if err := verify(tx); err != nil {
			return err
		}
		superseded, err := db.BindRawTelemetryReceiptTx(tx, obj)
		if err != nil {
			return err
		}
		if err := db.PruneRawTelemetryRowsTx(tx, receipt.AttemptID, receipt.Kind); err != nil {
			return err
		}
		released = superseded
		return nil
	})
	if err != nil {
		return err
	}
	return releaseLocal(ctx, database, released)
}

// FinalizeTimeseries records the summary and a verified R2 receipt for the
// decoded stream, then prunes relational samples, all in one SQLite write
// transaction. The receipt must describe exactly the bytes stream was decoded
// from, the summary is derived from those samples, and every relational row
// must be a value-equal sample of them; otherwise nothing is recorded and the
// rows stay. tenant, when non-empty, is the ingestion-assigned tenant for the
// summary. Repeating the call is safe: the unit is idempotent for the same
// bytes and a conflicting recorded receipt changes nothing. Canceling ctx
// stops the unit's SQLITE_BUSY retries.
func FinalizeTimeseries(ctx context.Context, database *sql.DB, jobID, runID int64, stream *TimeseriesStream, tenant string, receipt Receipt) error {
	return finalizeTimeseries(ctx, database, jobID, runID, stream, tenant, receipt, nil)
}

func finalizeTimeseries(ctx context.Context, database *sql.DB, jobID, runID int64, stream *TimeseriesStream, tenant string, receipt Receipt, baseline *receiptBaseline) error {
	if stream == nil {
		return fmt.Errorf("timeseries archive requires a decoded raw source")
	}
	if err := stream.require("timeseries", runID, len(stream.Samples)); err != nil {
		return err
	}
	if err := checkReceipt(receipt, jobID, runID, db.TimeseriesRawKind, stream.identity); err != nil {
		return err
	}
	if tenant != "" {
		for i := range stream.Samples {
			stream.Samples[i].Tenant = tenant
		}
	}
	// Derived from the receipted bytes alone, so it is the same on every retry.
	summary := db.SummarizeTimeseries(jobID, runID, stream.Samples)
	return finalizeAtomically(ctx, database, receipt, 1, baseline, func(tx *sql.Tx) error {
		rows, err := db.GetTimeseriesByRun(tx, runID)
		if err != nil {
			return err
		}
		if err := coverRows(rows, stream.Samples, timeseriesTS, timeseriesValuesEqual); err != nil {
			return err
		}
		return db.UpsertTimeseriesSummary(tx, summary)
	})
}

// FinalizeRich records the per-attempt rollup derived from the decoded
// stream and a verified R2 receipt for exactly its bytes, then prunes both
// relational tables, all in one SQLite write transaction. Every relational
// process and GPU row must be a value-equal sample of the stream; otherwise
// nothing is recorded and the rows stay.
func FinalizeRich(ctx context.Context, database *sql.DB, jobID, runID int64, stream *RichStream, receipt Receipt) error {
	return finalizeRich(ctx, database, jobID, runID, stream, receipt, nil)
}

func finalizeRich(ctx context.Context, database *sql.DB, jobID, runID int64, stream *RichStream, receipt Receipt, baseline *receiptBaseline) error {
	if stream == nil {
		return fmt.Errorf("rich telemetry archive requires a decoded raw source")
	}
	if err := stream.require("rich telemetry", runID, len(stream.Samples)); err != nil {
		return err
	}
	if err := checkReceipt(receipt, jobID, runID, db.TelemetryRawKind, stream.identity); err != nil {
		return err
	}
	return finalizeAtomically(ctx, database, receipt, 1, baseline, func(tx *sql.Tx) error {
		rows, err := db.GetTelemetryByRun(tx, runID)
		if err != nil {
			return err
		}
		if err := coverRows(rows, stream.Samples, richTS, richValuesEqual); err != nil {
			return err
		}
		// Attempt bounds and device assignment are read in this transaction.
		rollup, err := db.BuildRichTelemetryRollupForJob(tx, jobID, runID, stream.Samples)
		if err != nil {
			return err
		}
		return db.UpsertRichTelemetryRollup(tx, rollup)
	})
}

// FinalizeHost verifies host observations against their relational rows (or
// an existing receipt on retry) and the retained coverage rollup, records the
// R2 receipt for exactly the decoded bytes, and prunes the relational
// samples, all in one SQLite write transaction. The compact coverage rollup
// remains.
func FinalizeHost(ctx context.Context, database *sql.DB, jobID, runID int64, stream *HostStream, receipt Receipt) error {
	return finalizeHost(ctx, database, jobID, runID, stream, receipt, nil)
}

func finalizeHost(ctx context.Context, database *sql.DB, jobID, runID int64, stream *HostStream, receipt Receipt, baseline *receiptBaseline) error {
	if stream == nil {
		return fmt.Errorf("host telemetry archive requires a decoded raw source")
	}
	if err := stream.require("host telemetry", runID, len(stream.Samples)); err != nil {
		return err
	}
	if err := checkReceipt(receipt, jobID, runID, db.HostTelemetryRawKind, stream.identity); err != nil {
		return err
	}
	samples := stream.Samples
	// Relational rows are read in nanosecond order, and a wall-clock
	// adjustment may reorder timestamps relative to the append-only stream.
	// Compare in that order without changing the stream; a stable sort keeps
	// equal timestamps in stream order, as stored.
	byNano := func(a, b hosttelemetry.Sample) int { return cmp.Compare(a.TsUnixNano, b.TsUnixNano) }
	ordered := samples
	if !slices.IsSortedFunc(samples, byNano) {
		ordered = slices.Clone(samples)
		slices.SortStableFunc(ordered, byNano)
	}
	return finalizeAtomically(ctx, database, receipt, hosttelemetry.Version, baseline, func(tx *sql.Tx) error {
		var owner int64
		if err := tx.QueryRow(`SELECT job_id FROM job_attempts WHERE id = ?`, runID).Scan(&owner); err != nil {
			return fmt.Errorf("resolve host telemetry attempt: %w", err)
		}
		if owner != jobID {
			return fmt.Errorf("attempt %d belongs to job %d, not job %d", runID, owner, jobID)
		}
		rollup, err := db.GetHostTelemetryRollup(tx, runID)
		if err != nil {
			return err
		}
		if rollup == nil || rollup.JobID != jobID || rollup.SampleCount != len(samples) {
			return fmt.Errorf("host telemetry rollup does not match raw archive")
		}
		relational, err := db.GetHostTelemetryByRun(tx, runID)
		if err != nil {
			return err
		}
		if len(relational) > 0 {
			// Rows may trail the receipted bytes: a checkpoint bound after a
			// snapshot retains only the tail beyond the rollup, never the
			// whole prefix. Every retained row must still be a value-equal
			// sample of the receipted bytes; a row those bytes do not contain
			// is refused, never destroyed.
			if err := coverRows(relational, ordered, hostTS, hostValuesEqual); err != nil {
				return err
			}
			return nil
		}
		existing, err := db.GetRawTelemetryObject(tx, runID, db.HostTelemetryRawKind)
		if err != nil {
			return err
		}
		if existing == nil || existing.SHA256 == "" {
			return fmt.Errorf("host telemetry rows are absent without a verified archive receipt")
		}
		if existing.SHA256 != receipt.SHA256 && (!existing.Durable() || existing.Complete()) {
			return fmt.Errorf("host telemetry retry differs from its archived receipt")
		}
		return nil
	})
}

// PublishTimeseries publishes the decoded stream's exact bytes and finalizes
// them. Publish re-verifies the source against the decoded identity before
// any upload, so a source that changed after decoding is refused. On any
// publication failure the relational rows are untouched. Canceling ctx stops
// publication and the finalization transaction's SQLITE_BUSY retries;
// nothing else limits how long finalization waits for the SQLite writer.
func PublishTimeseries(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64, stream *TimeseriesStream, tenant string) error {
	if stream == nil {
		return fmt.Errorf("timeseries archive requires a decoded raw source")
	}
	if err := stream.require("timeseries", runID, len(stream.Samples)); err != nil {
		return err
	}
	receipt, err := Publish(ctx, store, jobID, runID, db.TimeseriesRawKind, stream.r, stream.identity)
	if err != nil {
		return PendingError(jobID, runID, db.TimeseriesRawKind, err)
	}
	return FinalizeTimeseries(ctx, database, jobID, runID, stream, tenant, receipt)
}

// PublishRich publishes the decoded rich stream's exact bytes and finalizes
// them.
func PublishRich(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64, stream *RichStream) error {
	if stream == nil {
		return fmt.Errorf("rich telemetry archive requires a decoded raw source")
	}
	if err := stream.require("rich telemetry", runID, len(stream.Samples)); err != nil {
		return err
	}
	receipt, err := Publish(ctx, store, jobID, runID, db.TelemetryRawKind, stream.r, stream.identity)
	if err != nil {
		return PendingError(jobID, runID, db.TelemetryRawKind, err)
	}
	return FinalizeRich(ctx, database, jobID, runID, stream, receipt)
}

// PublishHost publishes a decoded complete host-observation stream and
// returns its receipt for FinalizeHost.
func PublishHost(ctx context.Context, store ObjectStore, jobID, runID int64, stream *HostStream) (Receipt, error) {
	if stream == nil {
		return Receipt{}, fmt.Errorf("host telemetry archive requires a decoded raw source")
	}
	if err := stream.require("host telemetry", runID, len(stream.Samples)); err != nil {
		return Receipt{}, err
	}
	receipt, err := Publish(ctx, store, jobID, runID, db.HostTelemetryRawKind, stream.r, stream.identity)
	if err != nil {
		return Receipt{}, PendingError(jobID, runID, db.HostTelemetryRawKind, err)
	}
	return receipt, nil
}

// PendingError explains that the source was retained and how to resume. The
// cause stays inspectable with errors.Is.
func PendingError(jobID, runID int64, kind string, err error) error {
	return fmt.Errorf("raw %s telemetry for job %d attempt %d remains pending in SQLite (resume with `weft db archive-telemetry --apply --run %d`): %w",
		kind, jobID, runID, runID, err)
}
