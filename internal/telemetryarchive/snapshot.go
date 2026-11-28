package telemetryarchive

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/osteele/weft/internal/db"
)

// bankRowsSnapshot publishes the rows known to this client without claiming
// producer EOF. Their summary, byte receipt and eviction commit atomically;
// complete producer-source backfill remains eligible.
func bankRowsSnapshot[T any](ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64, kind string, rows []T) (resultErr error) {
	file, err := os.CreateTemp("", "weft-telemetry-snapshot-*")
	if err != nil {
		return PendingError(jobID, runID, kind, fmt.Errorf("create snapshot spool: %w", err))
	}
	defer func() {
		if err := file.Close(); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("close snapshot spool %s: %w", file.Name(), err))
		}
		if err := os.Remove(file.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
			resultErr = errors.Join(resultErr, fmt.Errorf("remove snapshot spool %s: %w", file.Name(), err))
		}
	}()
	buffer := bufio.NewWriter(file)
	encoder := json.NewEncoder(buffer)
	for i := range rows {
		if err := ctx.Err(); err != nil {
			return PendingError(jobID, runID, kind, err)
		}
		if err := encoder.Encode(&rows[i]); err != nil {
			return PendingError(jobID, runID, kind, fmt.Errorf("encode snapshot: %w", err))
		}
	}
	if err := buffer.Flush(); err != nil {
		return PendingError(jobID, runID, kind, fmt.Errorf("flush snapshot spool: %w", err))
	}
	receipt, err := PublishSnapshot(ctx, store, jobID, runID, kind, file, Expectation{})
	if err != nil {
		return PendingError(jobID, runID, kind, err)
	}
	switch kind {
	case db.TimeseriesRawKind:
		stream, err := DecodeTimeseries(file)
		if err != nil {
			return PendingError(jobID, runID, kind, err)
		}
		return finalizeTimeseries(ctx, database, jobID, runID, stream, rowsTenant(stream.Samples), receipt, &receiptBaseline{})
	case db.TelemetryRawKind:
		stream, err := DecodeRich(file)
		if err != nil {
			return PendingError(jobID, runID, kind, err)
		}
		return finalizeRich(ctx, database, jobID, runID, stream, receipt, &receiptBaseline{})
	case db.HostTelemetryRawKind:
		stream, err := DecodeHost(file)
		if err != nil {
			return PendingError(jobID, runID, kind, err)
		}
		return finalizeHost(ctx, database, jobID, runID, stream, receipt, &receiptBaseline{})
	default:
		return fmt.Errorf("unsupported raw snapshot kind %q", kind)
	}
}
