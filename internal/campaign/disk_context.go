package campaign

import (
	"context"
	"database/sql"
)

// Disk telemetry uses the same cancellation budget as the estimate, including
// the read-modify-write of placement explanations when a sample is rejected.
type diskTelemetryDB struct {
	ctx      context.Context
	database *sql.DB
}

func (database diskTelemetryDB) Exec(query string, args ...any) (sql.Result, error) {
	return database.database.ExecContext(database.ctx, query, args...)
}

func (database diskTelemetryDB) QueryRow(query string, args ...any) *sql.Row {
	return database.database.QueryRowContext(database.ctx, query, args...)
}
