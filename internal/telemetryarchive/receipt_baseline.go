package telemetryarchive

import (
	"database/sql"
	"fmt"

	"github.com/osteele/weft/internal/db"
)

// Producer finalization does not use a baseline. Archival requires the exact
// observed custody to remain current; a nil object requires the registry row
// to remain absent. A replacement pending path must not be released by a stale
// banker; an acknowledged release of the same durable bytes is idempotent.
type receiptBaseline struct {
	object *db.RawTelemetryObject
}

func (baseline *receiptBaseline) check(tx *sql.Tx, receipt Receipt) error {
	if baseline == nil {
		return nil
	}
	current, err := db.GetRawTelemetryObject(tx, receipt.AttemptID, receipt.Kind)
	if err != nil {
		return err
	}
	expected := baseline.object
	if current == nil && expected == nil {
		return nil
	}
	if current != nil && expected != nil && current.JobID == expected.JobID &&
		current.AttemptID == expected.AttemptID && current.Kind == expected.Kind &&
		current.R2Key == expected.R2Key && current.SHA256 == expected.SHA256 &&
		current.SizeBytes == expected.SizeBytes &&
		(current.StoredPath == expected.StoredPath || current.StoredPath == "" && current.Durable()) &&
		current.SchemaVersion == expected.SchemaVersion && current.Durable() == expected.Durable() {
		return nil
	}
	return fmt.Errorf("%w: raw %s telemetry custody changed while publication was prepared for job %d attempt %d",
		db.ErrRawTelemetryIdentityConflict, receipt.Kind, receipt.JobID, receipt.AttemptID)
}
