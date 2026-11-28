package daemonapi

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"time"
)

// Scoped status scans must not consume the connections used by placement,
// reconciliation and the writer. A single read-only connection also prevents
// independent subscribers from scanning the same wide view concurrently.
func openScopedJobsReader(parent context.Context, database *sql.DB) (*sql.DB, error) {
	if database == nil {
		return nil, nil // Metadata-only servers do not expose job subscriptions.
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	var path string
	if err := database.QueryRowContext(ctx, `SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&path); err != nil {
		return nil, fmt.Errorf("locate scoped status database: %w", err)
	}
	if path == "" {
		return nil, fmt.Errorf("scoped status subscriptions require a file-backed database")
	}
	uri := url.URL{Scheme: "file", Path: path}
	query := url.Values{"mode": {"ro"}, "_pragma": {"busy_timeout(1000)", "foreign_keys(ON)"}}
	uri.RawQuery = query.Encode()
	reader, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, fmt.Errorf("open scoped status database: %w", err)
	}
	reader.SetMaxOpenConns(1)
	reader.SetMaxIdleConns(1)
	if err := reader.PingContext(ctx); err != nil {
		reader.Close()
		return nil, fmt.Errorf("connect scoped status database: %w", err)
	}
	return reader, nil
}
