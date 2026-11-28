package telemetryarchive

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/timeseriescache"
)

// ErrNoRawObject means no raw object is registered for the attempt/kind. It
// is not evidence that the attempt produced no telemetry.
var ErrNoRawObject = errors.New("no raw telemetry object is registered")

// Raw-object provenance values reported by ReadRaw. SourceUnion marks a
// provisional read-side merge of a verified recorded prefix with unbanked
// relational observations; no R2 receipt describes the merged bytes.
const (
	SourceCache = "cache"
	SourceR2    = "r2"
	SourceUnion = "r2+db"
)

// ObjectReader fetches R2 object bodies. *r2.Client implements it.
type ObjectReader interface {
	GetObjectReader(ctx context.Context, key string) (io.ReadCloser, error)
}

// ReaderOpener lazily constructs an ObjectReader so cache hits do not need R2
// credentials.
type ReaderOpener func() (ObjectReader, error)

// RawObject is one verified raw stream and where it came from.
//
// The stream is an owned, verified, seekable file — never a byte slice. Reads
// stream the R2 body through a bounded buffer into a temporary spool (or open
// the verified OS cache entry) and check the receipt's exact size and digest
// before any caller can read a byte, so a large or corrupt recorded size can
// cause neither an avoidable allocation nor an integer-size failure. The
// descriptor stays readable after the read's context is gone and even if the
// OS later evicts the cache entry's name. Close must be called exactly once on
// every outcome; it removes any owned spool file.
type RawObject struct {
	// File holds the verified bytes, open and positioned at the start of the
	// stream. It is the only way to read them.
	File   *os.File
	Source string
	Object db.RawTelemetryObject
	// DigestVerified is false for legacy receipts that recorded a size but
	// no SHA-256 (their bytes are size-checked) and for provisional union
	// reads, whose merged bytes no receipt describes.
	DigestVerified bool
	// CacheErr reports a failed cache fill. The returned bytes are still
	// verified and readable; only the optimization failed.
	CacheErr error

	// spool names an owned temporary file that Close removes. A cache hit
	// leaves the shared cache entry in place.
	spool string
}

// Close releases the stream's descriptor and removes any owned spool file. It
// is safe to call on every outcome, including a nil result, and reports rather
// than ignores a failed removal.
func (o *RawObject) Close() error {
	if o == nil || o.File == nil {
		return nil
	}
	err := o.File.Close()
	o.File = nil
	if path := o.spool; path != "" {
		o.spool = ""
		if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			err = errors.Join(err, fmt.Errorf("remove spooled raw telemetry %s: %w", path, rmErr))
		}
	}
	return err
}

// ReadRaw returns the exact known raw stream for one attempt and kind as an
// owned, verified, seekable file. Registered R2 objects are served from the
// verified OS cache or fetched from R2 and checked against their recorded size
// and digest before exposure. Local legacy blobs are migration inputs, not
// output authority: bank them before reading. Missing or unavailable R2 data is
// an error, never a local durable fallback or empty telemetry.
//
// A registered snapshot is recoverable known bytes, not complete-stream
// authority: when SQLite still holds observations the recorded object does not
// cover, the read is the verified union of the recorded prefix and those
// observations, reported with SourceUnion and no R2 identity — a receipt that
// belongs to the prefix must never describe the merged whole. The recorded
// object, its rows and the cache are left untouched; conflicting overlaps
// refuse the read. The caller owns the result and must Close it exactly once.
func ReadRaw(ctx context.Context, database *sql.DB, open ReaderOpener, jobID, runID int64, kind string) (*RawObject, error) {
	obj, err := db.GetRawTelemetryObject(database, runID, kind)
	if err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, fmt.Errorf("%w for job %d attempt %d %s", ErrNoRawObject, jobID, runID, kind)
	}
	if obj.JobID != jobID || obj.AttemptID != runID {
		return nil, fmt.Errorf("%w: raw %s object for attempt %d is recorded for job %d, not job %d",
			db.ErrRawTelemetryIdentityConflict, kind, runID, obj.JobID, jobID)
	}
	if obj.R2Key == "" {
		return nil, fmt.Errorf("%w: raw %s telemetry for job %d attempt %d has no recorded R2 receipt; bank its retained migration source with `weft db archive-telemetry --apply --run %d`",
			db.ErrRawTelemetryReceiptRequired, kind, jobID, runID, runID)
	}
	raw, err := readFromR2(ctx, open, *obj)
	if err != nil {
		return nil, err
	}
	if obj.Complete() {
		return raw, nil
	}
	return unionRaw(ctx, database, runID, kind, raw)
}

func readFromR2(ctx context.Context, open ReaderOpener, obj db.RawTelemetryObject) (*RawObject, error) {
	entry := timeseriescache.Entry{JobID: obj.JobID, RunID: obj.AttemptID, Kind: obj.Kind, SHA256: obj.SHA256, Size: obj.SizeBytes}
	hasDigest := obj.SHA256 != ""
	if hasDigest {
		if file, ok := timeseriescache.Open(entry); ok {
			return &RawObject{File: file, Source: SourceCache, Object: obj, DigestVerified: true}, nil
		}
	}
	if obj.SizeBytes <= 0 {
		return nil, fmt.Errorf("raw %s telemetry for job %d attempt %d at %s has no recorded size to verify", obj.Kind, obj.JobID, obj.AttemptID, obj.R2Key)
	}
	if open == nil {
		return nil, fmt.Errorf("raw %s telemetry for job %d attempt %d is in R2 at %s but no R2 client is available", obj.Kind, obj.JobID, obj.AttemptID, obj.R2Key)
	}
	reader, err := open()
	if err != nil {
		return nil, fmt.Errorf("raw %s telemetry for job %d attempt %d is in R2 at %s: open R2: %w", obj.Kind, obj.JobID, obj.AttemptID, obj.R2Key, err)
	}
	body, err := reader.GetObjectReader(ctx, obj.R2Key)
	if err != nil {
		if r2.IsNotFound(err) {
			return nil, fmt.Errorf("raw %s telemetry for job %d attempt %d is registered at %s but R2 has no such object: %w", obj.Kind, obj.JobID, obj.AttemptID, obj.R2Key, err)
		}
		return nil, fmt.Errorf("fetch raw %s telemetry for job %d attempt %d from %s: %w", obj.Kind, obj.JobID, obj.AttemptID, obj.R2Key, err)
	}
	// The body is network state. It is closed on every path below; the only
	// thing that escapes this function is an owned, verified local file, so a
	// canceled context or failed verification can never leak either.
	raw, err := spoolVerified(ctx, body, obj, entry, hasDigest)
	closeErr := body.Close()
	if closeErr != nil {
		closeErr = fmt.Errorf("close raw %s telemetry for job %d attempt %d from %s: %w", obj.Kind, obj.JobID, obj.AttemptID, obj.R2Key, closeErr)
	}
	if err != nil || closeErr != nil {
		return nil, errors.Join(err, closeErr, raw.Close())
	}
	return raw, nil
}

// spoolVerified streams the R2 body through a bounded buffer into an owned
// temporary file and verifies the receipt's exact size and digest before any
// caller can read a byte. On a verification failure the spool still holds
// unverified bytes and the caller must Close (and so remove) it. On success the
// spool is positioned at the stream's start and the cache fill, when one
// applies, is attempted as an optimization. The network body is closed by the
// caller.
func spoolVerified(ctx context.Context, body io.Reader, obj db.RawTelemetryObject, entry timeseriescache.Entry, hasDigest bool) (*RawObject, error) {
	spool, err := os.CreateTemp("", "weft-raw-telemetry-*.jsonl")
	if err != nil {
		return nil, fmt.Errorf("spool raw %s telemetry for job %d attempt %d: %w", obj.Kind, obj.JobID, obj.AttemptID, err)
	}
	raw := &RawObject{File: spool, Source: SourceR2, Object: obj, DigestVerified: hasDigest, spool: spool.Name()}
	hash := sha256.New()
	sink := io.Writer(spool)
	if hasDigest {
		sink = io.MultiWriter(spool, hash)
	}
	// Read one byte past the recorded size so an oversized object is detected
	// without reading an unbounded body. Reads fail once ctx is done, so a
	// canceled client stops spooling instead of draining the body.
	n, err := io.Copy(sink, io.LimitReader(cancelingReader{ctx: ctx, r: body}, obj.SizeBytes+1))
	if err != nil {
		return raw, fmt.Errorf("fetch raw %s telemetry for job %d attempt %d from %s: %w", obj.Kind, obj.JobID, obj.AttemptID, obj.R2Key, err)
	}
	if n != obj.SizeBytes {
		return raw, fmt.Errorf("raw %s telemetry for job %d attempt %d at %s failed verification: R2 returned %d bytes, receipt records %d",
			obj.Kind, obj.JobID, obj.AttemptID, obj.R2Key, n, obj.SizeBytes)
	}
	if hasDigest {
		if got := hex.EncodeToString(hash.Sum(nil)); got != obj.SHA256 {
			return raw, fmt.Errorf("raw %s telemetry for job %d attempt %d at %s failed verification: sha256 %s, receipt records %s",
				obj.Kind, obj.JobID, obj.AttemptID, obj.R2Key, got, obj.SHA256)
		}
	}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		return raw, fmt.Errorf("rewind raw %s telemetry for job %d attempt %d: %w", obj.Kind, obj.JobID, obj.AttemptID, err)
	}
	if hasDigest {
		// A failed fill is reported, never fatal: the verified spool remains
		// readable either way.
		raw.CacheErr = timeseriescache.Fill(entry, spool)
		if _, seekErr := spool.Seek(0, io.SeekStart); seekErr != nil {
			return raw, fmt.Errorf("rewind raw %s telemetry for job %d attempt %d: %w", obj.Kind, obj.JobID, obj.AttemptID, seekErr)
		}
	}
	return raw, nil
}

// cancelingReader fails reads once ctx is done, so a canceled read stops
// spooling instead of draining an unbounded network body.
type cancelingReader struct {
	ctx context.Context
	r   io.Reader
}

func (c cancelingReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// SpoolRawFallback streams a provisional legacy R2 object or relational-row
// encoding into an owned, seekable file. The writer runs before this returns;
// the caller closes the returned object. These bytes carry their source label,
// not a registered digest or complete-stream claim.
func SpoolRawFallback(source string, write func(io.Writer) error) (*RawObject, error) {
	spool, err := os.CreateTemp("", "weft-raw-telemetry-*.jsonl")
	if err != nil {
		return nil, fmt.Errorf("spool raw telemetry fallback: %w", err)
	}
	raw := &RawObject{File: spool, Source: source, spool: spool.Name()}
	if err := write(spool); err != nil {
		return nil, errors.Join(fmt.Errorf("spool raw telemetry fallback: %w", err), raw.Close())
	}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		return nil, errors.Join(fmt.Errorf("rewind spooled raw telemetry fallback: %w", err), raw.Close())
	}
	return raw, nil
}
