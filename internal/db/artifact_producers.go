package db

import (
	"context"
	"database/sql"
	"fmt"
	"path"
	"strings"

	"github.com/osteele/weft/internal/artifactspec"
)

// ResolveArtifactProducer separates a consumer's immutable version label from
// the job publishing it. jobs.produces is the persisted declaration authority;
// artifacts is only a download cache. Newer job IDs supersede older declarations
// regardless of readiness. Never skip failed or tombstoned replacements and
// accidentally resurrect an older publication.
//
// ctx is the owning pass's context: the declaration scan is a full declaration
// enumeration on busy ledgers, so it must stop when the pass is canceled and
// release its connection for the selected-job read.
func ResolveArtifactProducer(ctx context.Context, database *sql.DB, artifactPath string, version int64) (*Job, error) {
	// The numeric-tail predicate is only a candidate filter (also accepting
	// leading zeroes and +). ParseProducesSpec validates the last colon and
	// int64 syntax. Read no full jobs until one publisher has been selected.
	// `produces IS NOT NULL` matches the partial covering declaration index so
	// the scan reads compact (id, produces) entries instead of full job rows;
	// it never changes candidate membership, because a NULL declaration yields
	// no json_each rows either.
	rows, err := database.QueryContext(ctx, `
		SELECT j.id, p.value
		FROM jobs j, json_each(CASE WHEN json_valid(j.produces) THEN j.produces ELSE '[]' END) p
		WHERE j.produces IS NOT NULL
			AND p.type = 'text' AND (j.id = ? OR
			CAST(substr(p.value, length(rtrim(p.value, '0123456789')) + 1) AS INTEGER) = ?)
		ORDER BY j.id DESC`, version, version)
	if err != nil {
		return nil, err
	}
	selected := version // Convention outputs may have no explicit declaration.
	wanted := cleanProducerPath(artifactPath)
	for rows.Next() {
		var id int64
		var raw string
		if err := rows.Scan(&id, &raw); err != nil {
			rows.Close()
			return nil, err
		}
		decl := artifactspec.ParseProducesSpec(raw)
		declVersion := decl.Version
		if declVersion == 0 {
			declVersion = id
		}
		declPath := cleanProducerPath(decl.Path)
		if declVersion == version && declPath != "." &&
			(wanted == declPath || strings.HasPrefix(wanted, declPath+"/")) {
			selected = id
			break
		}
	}
	rowErr := rows.Err()
	rows.Close() // Release the connection before reading the authoritative view.
	if rowErr != nil {
		return nil, rowErr
	}
	producer, err := GetJobByIDContext(ctx, database, selected)
	if err != nil {
		return nil, err
	}
	if producer != nil && producer.Tombstoned {
		return nil, fmt.Errorf("artifact version %d publisher wj%d is tombstoned", version, selected)
	}
	return producer, nil
}

// GetJobByIDContext retrieves a job from the authoritative status view.
// Pool waits and SQL execution observe the caller's context.
func GetJobByIDContext(ctx context.Context, database *sql.DB, id int64) (*Job, error) {
	jobs, err := queryJobs(ctx, database, fmt.Sprintf(`SELECT %s FROM job_status WHERE id = ?`, jobSelectColumns), id)
	if err != nil {
		return nil, err
	}
	if len(jobs) == 0 {
		return nil, nil
	}
	return jobs[0], nil
}

func cleanProducerPath(value string) string {
	return path.Clean(strings.TrimPrefix(strings.TrimSpace(strings.ReplaceAll(value, `\`, "/")), "/"))
}
