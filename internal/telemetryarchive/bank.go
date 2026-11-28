package telemetryarchive

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
)

// ErrRowsNotCovered means an attempt's relational rows cannot be proven to be
// the samples in the raw object already recorded for it, so they are kept.
var ErrRowsNotCovered = errors.New("relational rows are not covered by the recorded raw object")

// maxUnsizedRecordedObject bounds a fetch of a legacy remote object whose
// receipt recorded no size.
const maxUnsizedRecordedObject = 1 << 30

// ArchiveTimeseriesRows moves known samples to verified R2 custody and evicts
// the covered local cache rows. Snapshot custody does not prove producer EOF.
// A snapshot already in the registry is rolled forward over observations that
// arrived after it was bound; a complete stream keeps its stricter authority.
func ArchiveTimeseriesRows(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
	rows, err := db.GetTimeseriesByRun(database, runID)
	if err != nil || len(rows) == 0 {
		return err
	}
	obj, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil {
		return err
	}
	if obj == nil {
		return bankRowsSnapshot(ctx, database, store, jobID, runID, db.TimeseriesRawKind, rows)
	}
	obj, err = ensureArchiveReceipt(ctx, database, store, obj)
	if err != nil {
		return PendingError(jobID, runID, db.TimeseriesRawKind, err)
	}
	src, release, err := openRecorded(ctx, store, *obj, jobID, runID)
	if err != nil {
		return PendingError(jobID, runID, db.TimeseriesRawKind, err)
	}
	defer release()
	stream, err := DecodeTimeseries(src)
	if err != nil {
		return PendingError(jobID, runID, db.TimeseriesRawKind, err)
	}
	if err := matchesRecorded(*obj, stream.identity); err != nil {
		return PendingError(jobID, runID, db.TimeseriesRawKind, err)
	}
	if obj.Complete() {
		// Complete-stream authority is immutable: rows must be covered by the
		// recorded stream, never rolled into a replacement snapshot.
		return FinalizeTimeseries(ctx, database, jobID, runID, stream, rowsTenant(rows), recordedReceipt(obj))
	}
	union, err := unionSamples(stream.Samples, rows, timeseriesTS, timeseriesValuesEqual)
	if err != nil {
		return PendingError(jobID, runID, db.TimeseriesRawKind, err)
	}
	if len(union) == len(stream.Samples) {
		// Every known observation is already in the recorded bytes: re-binding
		// the same receipt is a no-op and covered rows are evicted.
		return finalizeTimeseries(ctx, database, jobID, runID, stream, rowsTenant(rows), recordedReceipt(obj), &receiptBaseline{object: obj})
	}
	return bankUnionSnapshot(ctx, database, store, jobID, runID, db.TimeseriesRawKind, union,
		func(r io.ReadSeeker, identity Expectation, samples []db.TimeseriesSample) *TimeseriesStream {
			return &TimeseriesStream{source: source{r: r, identity: identity}, Samples: samples}
		},
		func(unionStream *TimeseriesStream, receipt Receipt) error {
			return finalizeTimeseries(ctx, database, jobID, runID, unionStream, rowsTenant(rows), receipt, &receiptBaseline{object: obj})
		})
}

// rowsTenant is the ingestion-assigned tenant of relational timeseries rows,
// which a recorded producer stream may not carry.
func rowsTenant(rows []db.TimeseriesSample) string {
	for _, row := range rows {
		if row.Tenant != "" {
			return row.Tenant
		}
	}
	return ""
}

// ArchiveRichRows is ArchiveTimeseriesRows for rich resource telemetry. A
// recorded snapshot rolls forward over later observations; a complete stream
// keeps its stricter authority.
func ArchiveRichRows(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
	rows, err := db.GetTelemetryByRun(database, runID)
	if err != nil || len(rows) == 0 {
		return err
	}
	obj, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil {
		return err
	}
	if obj == nil {
		return bankRowsSnapshot(ctx, database, store, jobID, runID, db.TelemetryRawKind, rows)
	}
	obj, err = ensureArchiveReceipt(ctx, database, store, obj)
	if err != nil {
		return PendingError(jobID, runID, db.TelemetryRawKind, err)
	}
	src, release, err := openRecorded(ctx, store, *obj, jobID, runID)
	if err != nil {
		return PendingError(jobID, runID, db.TelemetryRawKind, err)
	}
	defer release()
	stream, err := DecodeRich(src)
	if err != nil {
		return PendingError(jobID, runID, db.TelemetryRawKind, err)
	}
	if err := matchesRecorded(*obj, stream.identity); err != nil {
		return PendingError(jobID, runID, db.TelemetryRawKind, err)
	}
	if obj.Complete() {
		return FinalizeRich(ctx, database, jobID, runID, stream, recordedReceipt(obj))
	}
	union, err := unionSamples(stream.Samples, rows, richTS, richValuesEqual)
	if err != nil {
		return PendingError(jobID, runID, db.TelemetryRawKind, err)
	}
	if len(union) == len(stream.Samples) {
		return finalizeRich(ctx, database, jobID, runID, stream, recordedReceipt(obj), &receiptBaseline{object: obj})
	}
	return bankUnionSnapshot(ctx, database, store, jobID, runID, db.TelemetryRawKind, union,
		func(r io.ReadSeeker, identity Expectation, samples []db.TelemetrySample) *RichStream {
			return &RichStream{source: source{r: r, identity: identity}, Samples: samples}
		},
		func(unionStream *RichStream, receipt Receipt) error {
			return finalizeRich(ctx, database, jobID, runID, unionStream, receipt, &receiptBaseline{object: obj})
		})
}

// ArchiveHostRows preserves observed host rows or a legacy blob without
// promoting a live checkpoint into complete-stream authority. A recorded
// snapshot rolls forward over later observations, which may be only the tail
// beyond the retained rollup; a complete stream keeps its stricter authority.
func ArchiveHostRows(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
	obj, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind)
	if err != nil {
		return err
	}
	if obj == nil {
		rows, err := db.GetHostTelemetryByRun(database, runID)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		return bankRowsSnapshot(ctx, database, store, jobID, runID, db.HostTelemetryRawKind, rows)
	}
	obj, err = ensureArchiveReceipt(ctx, database, store, obj)
	if err != nil {
		return PendingError(jobID, runID, db.HostTelemetryRawKind, err)
	}
	rows, err := db.GetHostTelemetryByRun(database, runID)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	src, release, err := openRecorded(ctx, store, *obj, jobID, runID)
	if err != nil {
		return PendingError(jobID, runID, db.HostTelemetryRawKind, err)
	}
	defer release()
	stream, err := DecodeHost(src)
	if err != nil {
		return PendingError(jobID, runID, db.HostTelemetryRawKind, err)
	}
	if err := matchesRecorded(*obj, stream.identity); err != nil {
		return PendingError(jobID, runID, db.HostTelemetryRawKind, err)
	}
	if obj.Complete() {
		return FinalizeHost(ctx, database, jobID, runID, stream, recordedReceipt(obj))
	}
	union, err := unionSamples(stream.Samples, rows, hostTS, hostValuesEqual)
	if err != nil {
		return PendingError(jobID, runID, db.HostTelemetryRawKind, err)
	}
	if len(union) == len(stream.Samples) {
		return finalizeHost(ctx, database, jobID, runID, stream, recordedReceipt(obj), &receiptBaseline{object: obj})
	}
	return bankUnionSnapshot(ctx, database, store, jobID, runID, db.HostTelemetryRawKind, union,
		func(r io.ReadSeeker, identity Expectation, samples []hosttelemetry.Sample) *HostStream {
			return &HostStream{source: source{r: r, identity: identity}, Samples: samples}
		},
		func(unionStream *HostStream, receipt Receipt) error {
			return finalizeHost(ctx, database, jobID, runID, unionStream, receipt, &receiptBaseline{object: obj})
		})
}

// bankUnionSnapshot publishes a verified union of a recorded snapshot and
// currently known observations as a fresh content-addressed snapshot, then
// binds it and prunes the rows it covers in one finalization unit. The union's
// exact bytes are re-digested by the upload, so a spool that changed after
// encoding is refused; the finalizer re-proves row coverage inside its own
// write transaction. Any failure leaves the earlier snapshot, its receipt and
// the rows exactly as they were.
func bankUnionSnapshot[T any, S any](ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64, kind string,
	samples []T,
	build func(io.ReadSeeker, Expectation, []T) S,
	finalize func(S, Receipt) error,
) error {
	file, identity, release, err := spoolUnionJSONL(ctx, samples)
	if err != nil {
		return PendingError(jobID, runID, kind, err)
	}
	defer release()
	receipt, err := PublishSnapshot(ctx, store, jobID, runID, kind, file, identity)
	if err != nil {
		return PendingError(jobID, runID, kind, err)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return PendingError(jobID, runID, kind, fmt.Errorf("rewind union spool: %w", err))
	}
	return finalize(build(file, identity, samples), receipt)
}

func ensureArchiveReceipt(ctx context.Context, database *sql.DB, store ObjectStore, obj *db.RawTelemetryObject) (*db.RawTelemetryObject, error) {
	if obj.Durable() {
		return obj, nil
	}
	if obj.StoredPath == "" {
		return nil, db.ErrRawTelemetryReceiptRequired
	}
	if _, err := BankLocalObject(ctx, database, store, *obj); err != nil {
		return nil, err
	}
	refreshed, err := db.GetRawTelemetryObject(database, obj.AttemptID, obj.Kind)
	if err != nil {
		return nil, err
	}
	if refreshed == nil || !refreshed.Durable() {
		return nil, db.ErrRawTelemetryReceiptRequired
	}
	return refreshed, nil
}

func recordedReceipt(obj *db.RawTelemetryObject) Receipt {
	return Receipt{JobID: obj.JobID, AttemptID: obj.AttemptID, Kind: obj.Kind,
		Key: obj.R2Key, ETag: obj.ETag, Size: obj.SizeBytes, SHA256: obj.SHA256}
}

// openRecorded opens this attempt's verified R2 bytes as a seekable spool.
// An unbanked legacy blob may be the only source. A verified R2 receipt takes
// precedence over any superseded local path. It never guesses keys.
func openRecorded(ctx context.Context, store ObjectStore, obj db.RawTelemetryObject, jobID, runID int64) (io.ReadSeeker, func(), error) {
	if obj.JobID != jobID || obj.AttemptID != runID {
		return nil, nil, fmt.Errorf("%w: raw %s object for attempt %d is recorded for job %d, not job %d",
			db.ErrRawTelemetryIdentityConflict, obj.Kind, runID, obj.JobID, jobID)
	}
	if obj.StoredPath != "" && !obj.Durable() {
		if obj.SHA256 == "" {
			return nil, nil, fmt.Errorf("%w: legacy %s copy %s has no recorded digest", ErrSourceMismatch, obj.Kind, obj.StoredPath)
		}
		file, err := artifacts.OpenSystemBlob(obj.StoredPath)
		if err != nil {
			return nil, nil, fmt.Errorf("open legacy %s copy %s: %w", obj.Kind, obj.StoredPath, err)
		}
		return file, func() { _ = file.Close() }, nil
	}
	if obj.R2Key == "" {
		return nil, nil, fmt.Errorf("raw %s object for attempt %d records neither a local copy nor an R2 key", obj.Kind, obj.AttemptID)
	}
	if store == nil {
		return nil, nil, fmt.Errorf("%w: no R2 client", ErrPublicationUnverified)
	}
	limit := int64(maxUnsizedRecordedObject)
	if obj.SizeBytes > 0 {
		limit = obj.SizeBytes
	}
	body, err := store.GetObjectReader(ctx, obj.R2Key)
	if err != nil {
		return nil, nil, fmt.Errorf("read recorded %s object %s: %w", obj.Kind, obj.R2Key, err)
	}
	defer body.Close()
	spool, err := os.CreateTemp("", "weft-telemetry-recorded-*.jsonl")
	if err != nil {
		return nil, nil, fmt.Errorf("create spool for recorded %s object %s: %w", obj.Kind, obj.R2Key, err)
	}
	release := func() {
		_ = spool.Close()
		_ = os.Remove(spool.Name())
	}
	// One byte past the limit detects an oversized object without reading
	// an unbounded body.
	n, err := io.Copy(spool, io.LimitReader(body, limit+1))
	if err != nil {
		release()
		return nil, nil, fmt.Errorf("read recorded %s object %s: %w", obj.Kind, obj.R2Key, err)
	}
	if n > limit || (obj.SizeBytes > 0 && n != obj.SizeBytes) {
		release()
		return nil, nil, fmt.Errorf("%w: recorded %s object %s has more than %d bytes or not the %d bytes its receipt records",
			ErrSourceMismatch, obj.Kind, obj.R2Key, limit, obj.SizeBytes)
	}
	return spool, release, nil
}

// matchesRecorded checks the decoded identity against the size and digest
// recorded for the object, before anything is published.
func matchesRecorded(obj db.RawTelemetryObject, decoded Expectation) error {
	if obj.SHA256 == "" {
		return nil
	}
	if obj.SHA256 != decoded.SHA256 || (obj.SizeBytes > 0 && obj.SizeBytes != decoded.Size) {
		return fmt.Errorf("%w: recorded %s object holds %d bytes sha256 %s, receipt records %d bytes sha256 %s",
			ErrSourceMismatch, obj.Kind, decoded.Size, decoded.SHA256, obj.SizeBytes, obj.SHA256)
	}
	return nil
}

func timeseriesTS(s db.TimeseriesSample) int64 { return s.Ts }

// timeseriesValuesEqual compares measured values. Run identity is supplied by
// the registry and tenant is assigned by ingestion; neither changes the
// producer's measured values.
func timeseriesValuesEqual(a, b db.TimeseriesSample) bool {
	a.JobRunID, b.JobRunID = nil, nil
	a.Tenant, b.Tenant = "", ""
	return a == b
}

func richTS(s db.TelemetrySample) int64 { return s.Ts }

// richValuesEqual compares process and per-GPU measured values, ignoring the
// registry-supplied run identity, GPU row order, and nil-versus-empty
// observation lists. It normalizes copies, never the callers' samples.
func richValuesEqual(a, b db.TelemetrySample) bool {
	a.JobRunID, b.JobRunID = nil, nil
	a.GPUs = normalizedRichGPUs(a.GPUs)
	b.GPUs = normalizedRichGPUs(b.GPUs)
	return reflect.DeepEqual(a, b)
}

func normalizedRichGPUs(gpus []db.TelemetryGPUSample) []db.TelemetryGPUSample {
	if len(gpus) == 0 {
		return nil
	}
	out := slices.Clone(gpus)
	slices.SortFunc(out, func(a, b db.TelemetryGPUSample) int {
		return cmp.Compare(a.GPUIndex, b.GPUIndex)
	})
	for i := range out {
		if len(out[i].GPUObservations) == 0 {
			out[i].GPUObservations = nil
		}
	}
	return out
}

// BankResult describes one banked legacy local blob.
type BankResult struct {
	Receipt  Receipt
	Released string
}

// BankLocalObject moves a legacy local blob to verified R2 custody. Without
// complete-stream authority it uses a content-addressed snapshot key, which
// cannot reserve the later full stream's key or stop producer backfill.
// Source identity and the upload are verified before any local release. The
// release removes the exact superseded file and then acknowledges it, so a
// failed release leaves the recorded path discoverable and retried by the
// next pass.
func BankLocalObject(ctx context.Context, database *sql.DB, store ObjectStore, obj db.RawTelemetryObject) (BankResult, error) {
	if obj.StoredPath == "" {
		return BankResult{}, fmt.Errorf("raw %s telemetry for job %d attempt %d has no local copy to bank", obj.Kind, obj.JobID, obj.AttemptID)
	}
	var receipt Receipt
	if obj.Durable() {
		receipt = recordedReceipt(&obj)
	} else {
		if obj.SHA256 == "" || obj.SizeBytes <= 0 {
			return BankResult{}, fmt.Errorf("%w: legacy %s copy %s for job %d attempt %d has no recorded size and digest",
				ErrSourceMismatch, obj.Kind, obj.StoredPath, obj.JobID, obj.AttemptID)
		}
		file, err := artifacts.OpenSystemBlob(obj.StoredPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return BankResult{}, fmt.Errorf("legacy %s copy %s for job %d attempt %d is missing; the registry row is retained (recorded key %q)",
					obj.Kind, obj.StoredPath, obj.JobID, obj.AttemptID, obj.R2Key)
			}
			return BankResult{}, fmt.Errorf("open legacy %s copy %s: %w", obj.Kind, obj.StoredPath, err)
		}
		receipt, err = PublishSnapshot(ctx, store, obj.JobID, obj.AttemptID, obj.Kind, file, Expectation{Size: obj.SizeBytes, SHA256: obj.SHA256})
		closeErr := file.Close()
		if err != nil {
			return BankResult{}, fmt.Errorf("bank legacy %s copy %s for job %d attempt %d: %w", obj.Kind, obj.StoredPath, obj.JobID, obj.AttemptID, err)
		}
		if closeErr != nil {
			return BankResult{}, fmt.Errorf("close legacy %s copy %s: %w", obj.Kind, obj.StoredPath, closeErr)
		}
	}
	schema := obj.SchemaVersion
	if schema == 0 {
		schema = 1
	}
	released, err := bindReceipt(ctx, database, receipt, schema, &receiptBaseline{object: &obj})
	if err != nil {
		return BankResult{}, err
	}
	if err := releaseLocal(ctx, database, released); err != nil {
		return BankResult{Receipt: receipt}, err
	}
	return BankResult{Receipt: receipt, Released: released}, nil
}
