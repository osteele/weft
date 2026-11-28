package telemetryarchive

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
)

// A durable snapshot preserves known bytes without proving the producer's
// stream was complete, so observations that arrive after it was bound extend
// it rather than contradict it. The helpers here splice one verified recorded
// stream with currently known relational observations under one rule: a
// sample whose identity the recorded bytes already hold must carry an equal
// value. Equal samples deduplicate into the recorded bytes; differing values
// refuse the union with every source retained. Sample identities are the
// ingestion keys: ts for basic and rich telemetry, ts_unix_nano for host
// observations. Readers and archival share this implementation, so what a
// read exposes and what an archive publishes are always the same union.

// unionSamples merges relational observations into a recorded stream's
// samples. The result is the recorded prefix in stream order followed by the
// observations it lacked, in relational order. It never mutates its inputs.
func unionSamples[T any](recorded, rows []T, ts func(T) int64, equal func(a, b T) bool) ([]T, error) {
	if len(rows) == 0 {
		return recorded, nil
	}
	type indices struct {
		first int
		more  []int
	}
	union := recorded
	byTS := make(map[int64]indices, len(recorded))
	for i, sample := range recorded {
		stamp := ts(sample)
		if bucket, exists := byTS[stamp]; exists {
			bucket.more = append(bucket.more, i)
			byTS[stamp] = bucket
		} else {
			byTS[stamp] = indices{first: i}
		}
	}
	for _, row := range rows {
		stamp := ts(row)
		if bucket, exists := byTS[stamp]; exists {
			if equal(row, union[bucket.first]) || slices.ContainsFunc(bucket.more, func(i int) bool {
				return equal(row, union[i])
			}) {
				continue
			}
			return nil, fmt.Errorf("%w: relational observation at timestamp %d conflicts with the recorded raw object", ErrRowsNotCovered, stamp)
		}
		if len(union) == len(recorded) {
			union = make([]T, len(recorded), len(recorded)+len(rows))
			copy(union, recorded)
		}
		byTS[stamp] = indices{first: len(union)}
		union = append(union, row)
	}
	return union, nil
}

// spoolUnionJSONL writes samples as canonical JSONL into an owned temporary
// file, hashing the exact bytes as they are written, and rewinds the file.
// The identity is therefore the size and SHA-256 of exactly the bytes the
// samples were encoded from. The returned release closes and removes the
// spool; callers that hand the file to a caller-owned descriptor stop using
// it, exactly like the release of openRecorded.
func spoolUnionJSONL[T any](ctx context.Context, samples []T) (*os.File, Expectation, func(), error) {
	file, err := os.CreateTemp("", "weft-telemetry-union-*.jsonl")
	if err != nil {
		return nil, Expectation{}, nil, fmt.Errorf("create union spool: %w", err)
	}
	release := func() {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}
	digest := &countingHash{h: sha256.New()}
	buffer := bufio.NewWriter(io.MultiWriter(file, digest))
	encoder := json.NewEncoder(buffer)
	for i := range samples {
		if err := ctx.Err(); err != nil {
			release()
			return nil, Expectation{}, nil, err
		}
		if err := encoder.Encode(&samples[i]); err != nil {
			release()
			return nil, Expectation{}, nil, fmt.Errorf("encode union snapshot: %w", err)
		}
	}
	if err := buffer.Flush(); err != nil {
		release()
		return nil, Expectation{}, nil, fmt.Errorf("flush union spool: %w", err)
	}
	identity := Expectation{Size: digest.n, SHA256: hex.EncodeToString(digest.h.Sum(nil))}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		release()
		return nil, Expectation{}, nil, fmt.Errorf("rewind union spool: %w", err)
	}
	return file, identity, release, nil
}

func hostTS(s hosttelemetry.Sample) int64 { return s.TsUnixNano }

// hostValuesEqual compares measured host observations. Attempt identity is
// supplied by the registry and validated on its own; it is not a measurement.
func hostValuesEqual(a, b hosttelemetry.Sample) bool {
	a.AttemptID, b.AttemptID = 0, 0
	return reflect.DeepEqual(a, b)
}

// unionRaw extends a verified raw read with relational observations the
// recorded object does not hold. Without newer observations the read is
// returned unchanged, provenance included. With them, the verified union is
// spooled into an owned provisional stream that carries no R2 identity: no
// receipt describes the merged bytes, and the recorded object and its rows
// stay exactly as they are. raw is closed on every error and union outcome;
// the caller owns the returned descriptor either way.
func unionRaw(ctx context.Context, database *sql.DB, runID int64, kind string, raw *RawObject) (*RawObject, error) {
	switch kind {
	case db.TimeseriesRawKind:
		rows, err := db.GetTimeseriesByRun(database, runID)
		if err != nil {
			return nil, errors.Join(err, raw.Close())
		}
		if len(rows) == 0 {
			return raw, nil
		}
		return unionRawSamples(ctx, kind, raw, rows, decodeTimeseriesSamples, timeseriesTS, timeseriesValuesEqual)
	case db.TelemetryRawKind:
		rows, err := db.GetTelemetryByRun(database, runID)
		if err != nil {
			return nil, errors.Join(err, raw.Close())
		}
		if len(rows) == 0 {
			return raw, nil
		}
		return unionRawSamples(ctx, kind, raw, rows, decodeRichSamples, richTS, richValuesEqual)
	case db.HostTelemetryRawKind:
		rows, err := db.GetHostTelemetryByRun(database, runID)
		if err != nil {
			return nil, errors.Join(err, raw.Close())
		}
		if len(rows) == 0 {
			return raw, nil
		}
		return unionRawSamples(ctx, kind, raw, rows, decodeHostSamples, hostTS, hostValuesEqual)
	default:
		return raw, nil
	}
}

// unionRawSamples merges rows into a verified raw read. A read whose rows the
// recorded bytes already cover is the recorded read, rewound, with its
// original provenance. A read with rows beyond them is a provisional union
// whose only identity is itself; the recorded prefix descriptor is released.
func unionRawSamples[T any](ctx context.Context, kind string, raw *RawObject, rows []T,
	decode func(io.ReadSeeker) ([]T, Expectation, error),
	ts func(T) int64, equal func(a, b T) bool,
) (*RawObject, error) {
	samples, identity, err := decode(raw.File)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("decode recorded raw %s: %w", kind, err), raw.Close())
	}
	// The read path already verified durable bytes; this re-check ties the
	// decoded samples to the receipt before anything is merged with them.
	if err := matchesRecorded(raw.Object, identity); err != nil {
		return nil, errors.Join(err, raw.Close())
	}
	union, err := unionSamples(samples, rows, ts, equal)
	if err != nil {
		return nil, errors.Join(err, raw.Close())
	}
	if len(union) == len(samples) {
		if _, err := raw.File.Seek(0, io.SeekStart); err != nil {
			return nil, errors.Join(fmt.Errorf("rewind raw %s telemetry: %w", kind, err), raw.Close())
		}
		return raw, nil
	}
	file, _, release, err := spoolUnionJSONL(ctx, union)
	if err != nil {
		return nil, errors.Join(err, raw.Close())
	}
	if err := raw.Close(); err != nil {
		release()
		return nil, fmt.Errorf("release recorded raw %s after merging newer observations: %w", kind, err)
	}
	// The merged whole is provisional: it names its run but no R2 receipt,
	// and it is never written to the recorded object's cache entry.
	return &RawObject{
		File:     file,
		Source:   SourceUnion,
		Object:   db.RawTelemetryObject{JobID: raw.Object.JobID, AttemptID: raw.Object.AttemptID, Kind: kind},
		CacheErr: raw.CacheErr,
		spool:    file.Name(),
	}, nil
}

func decodeTimeseriesSamples(src io.ReadSeeker) ([]db.TimeseriesSample, Expectation, error) {
	stream, err := DecodeTimeseries(src)
	if err != nil {
		return nil, Expectation{}, err
	}
	return stream.Samples, stream.identity, nil
}

func decodeRichSamples(src io.ReadSeeker) ([]db.TelemetrySample, Expectation, error) {
	stream, err := DecodeRich(src)
	if err != nil {
		return nil, Expectation{}, err
	}
	return stream.Samples, stream.identity, nil
}

func decodeHostSamples(src io.ReadSeeker) ([]hosttelemetry.Sample, Expectation, error) {
	stream, err := DecodeHost(src)
	if err != nil {
		return nil, Expectation{}, err
	}
	return stream.Samples, stream.identity, nil
}
