package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"time"

	"github.com/osteele/weft/internal/telemetryarchive"
)

// telemetryItemTimeout bounds publishing or banking one attempt's raw stream.
const telemetryItemTimeout = 15 * time.Minute

// telemetryReadTimeout bounds fetching one raw stream on a cache miss.
const telemetryReadTimeout = 5 * time.Minute

// openTelemetryObjectStore opens the R2 store holding durable raw telemetry.
var openTelemetryObjectStore = func() (telemetryarchive.ObjectStore, error) {
	client, err := newR2ClientFromConfig()
	if err != nil {
		return nil, err
	}
	return client, nil
}

// telemetryObjectReader lets readers open R2 only on a cache miss.
func telemetryObjectReader() telemetryarchive.ReaderOpener {
	return func() (telemetryarchive.ObjectReader, error) {
		store, err := openTelemetryObjectStore()
		if err != nil {
			return nil, err
		}
		return store, nil
	}
}

// rawObjectOutput reports where verified raw samples came from, so callers
// can confirm run identity, size, digest and stream completeness.
type rawObjectOutput struct {
	Kind           string `json:"kind"`
	AttemptID      int64  `json:"attempt_id"`
	Source         string `json:"source"`
	R2Key          string `json:"r2_key,omitempty"`
	SizeBytes      int64  `json:"size_bytes"`
	SHA256         string `json:"sha256,omitempty"`
	DigestVerified bool   `json:"digest_verified"`
	// CompleteStream is true only when the object is bound to the canonical
	// complete producer stream key. A recoverable content-addressed snapshot
	// holds known bytes without proving the producer's stream was complete.
	CompleteStream bool `json:"complete_stream"`
}

// readRegisteredRaw reads one registered raw stream through the verified
// cache/R2 path and returns the owned, verified reader; the caller must Close
// it exactly once. When SQLite holds observations the registered object does
// not cover, the reader is the provisional verified union of the recorded
// prefix and those observations: it carries SourceUnion and no R2 identity,
// because no receipt describes the merged bytes. The fetch runs inside this
// function's bounded context, so what outlives it is only the verified local
// file. A failed cache fill is reported but does not fail the read.
func readRegisteredRaw(database *sql.DB, jobID, runID int64, kind string) (*telemetryarchive.RawObject, rawObjectOutput, error) {
	ctx, cancel := context.WithTimeout(context.Background(), telemetryReadTimeout)
	defer cancel()
	raw, err := telemetryarchive.ReadRaw(ctx, database, telemetryObjectReader(), jobID, runID, kind)
	if err != nil {
		return nil, rawObjectOutput{}, err
	}
	if raw.CacheErr != nil {
		fmt.Fprintf(os.Stderr, "Warning: raw %s telemetry for attempt %d was verified but not cached: %v\n", kind, runID, raw.CacheErr)
	}
	return raw, rawObjectOutput{
		Kind: kind, AttemptID: runID, Source: raw.Source, R2Key: raw.Object.R2Key,
		SizeBytes: raw.Object.SizeBytes, SHA256: raw.Object.SHA256, DigestVerified: raw.DigestVerified,
		CompleteStream: raw.Object.Complete(),
	}, nil
}
