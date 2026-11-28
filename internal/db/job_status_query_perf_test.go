package db

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
)

func explainQueryPlan(t *testing.T, database *sql.DB, query string, args ...interface{}) string {
	t.Helper()
	rows, err := database.Query(`EXPLAIN QUERY PLAN `+query, args...)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN: %v", err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var id, parent int
		var notUsed, detail string
		if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
			t.Fatalf("scan plan row: %v", err)
		}
		fmt.Fprintf(&b, "  %d|%d|%s|%s\n", id, parent, notUsed, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate plan rows: %v", err)
	}
	return b.String()
}
