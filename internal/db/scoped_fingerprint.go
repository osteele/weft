package db

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"
)

// scopedJobStatusQuery selects every job_status column for the jobs an
// agent session submitted from one project root: the rows a session-scoped
// dashboard shows. It filters exactly as ListJobsByAttribution does.
const scopedJobStatusQuery = `WITH scoped_job_ids AS MATERIALIZED (
	SELECT id FROM jobs
	WHERE tombstoned = 0
	  AND submitter_session = ?
	  AND submitter_session IS NOT NULL
	  AND submitter_session != ''
	  AND project_root = ?
	)
	SELECT job_status.*
	FROM scoped_job_ids CROSS JOIN job_status ON job_status.id = scoped_job_ids.id
	ORDER BY job_status.id`

// ScopedJobsFingerprinter reports an opaque version of a session scope's job
// rows. The version hashes every job_status column rather than a chosen
// subset, so a change to any field a dashboard might show changes it; there
// is no list of columns to fall out of date. The statement is prepared once,
// because job_status is a large view and re-planning it per check dominates
// the check's cost.
type ScopedJobsFingerprinter struct {
	stmt *sql.Stmt
}

func NewScopedJobsFingerprinter(database *sql.DB) (*ScopedJobsFingerprinter, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stmt, err := database.PrepareContext(ctx, scopedJobStatusQuery)
	if err != nil {
		return nil, fmt.Errorf("prepare scoped job fingerprint: %w", err)
	}
	return &ScopedJobsFingerprinter{stmt: stmt}, nil
}

func (f *ScopedJobsFingerprinter) Close() error {
	return f.stmt.Close()
}

// Fingerprint returns the scope's version and its job IDs in ascending order.
func (f *ScopedJobsFingerprinter) Fingerprint(ctx context.Context, submitterSession, projectRoot string) (string, []int64, error) {
	rows, err := f.stmt.QueryContext(ctx, submitterSession, projectRoot)
	if err != nil {
		return "", nil, fmt.Errorf("query scoped jobs: %w", err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return "", nil, err
	}
	idIndex := -1
	for i, name := range columns {
		if name == "id" {
			idIndex = i
		}
	}
	if idIndex < 0 {
		return "", nil, fmt.Errorf("job_status has no id column")
	}
	values := make([]sql.RawBytes, len(columns))
	dest := make([]any, len(columns))
	for i := range values {
		dest[i] = &values[i]
	}
	hash := sha256.New()
	var ids []int64
	var length [8]byte
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return "", nil, fmt.Errorf("scan scoped job: %w", err)
		}
		for _, value := range values {
			// Length-prefix each value and mark NULL distinctly, so adjacent
			// values cannot run together and NULL differs from "".
			if value == nil {
				hash.Write([]byte{0})
				continue
			}
			hash.Write([]byte{1})
			binary.BigEndian.PutUint64(length[:], uint64(len(value)))
			hash.Write(length[:])
			hash.Write(value)
		}
		id, err := strconv.ParseInt(string(values[idIndex]), 10, 64)
		if err != nil {
			return "", nil, fmt.Errorf("parse scoped job id %q: %w", values[idIndex], err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return "", nil, err
	}
	return hex.EncodeToString(hash.Sum(nil)[:16]), ids, nil
}
