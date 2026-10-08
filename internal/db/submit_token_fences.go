package db

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// ErrSubmitTokenFenced indicates that admission was refused because its submit token is permanently fenced.
var ErrSubmitTokenFenced = errors.New("submit token fenced")

// FenceSubmitToken permanently fences token and reports the job that holds it,
// if any. One statement records the fence together with the job bound to the
// token at that moment, so a job bound concurrently is either recorded as the
// holder or refused by the jobs_submit_token_fence triggers. The fence reserves
// the token for that job alone: if the job is later deleted, found becomes
// false and no other job can ever bind the token.
func FenceSubmitToken(tx dbExecer, token string, now time.Time) (jobID int64, found bool, err error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return 0, false, fmt.Errorf("submit token must not be empty")
	}
	if _, err := tx.Exec(`INSERT INTO submit_token_fences(token, fenced_at, bound_job_id)
		VALUES (?, ?, (SELECT id FROM jobs WHERE submit_token = ?))
		ON CONFLICT(token) DO NOTHING`,
		token, now.UTC().Format(time.RFC3339Nano), token); err != nil {
		return 0, false, err
	}
	var holder sql.NullInt64
	if err := tx.QueryRow(`SELECT j.id FROM submit_token_fences f
		LEFT JOIN jobs j ON j.id = f.bound_job_id AND j.submit_token = f.token
		WHERE f.token = ?`, token).Scan(&holder); err != nil {
		return 0, false, err
	}
	if !holder.Valid {
		return 0, false, nil
	}
	return holder.Int64, true, nil
}

// IsSubmitTokenFenced reports whether token is fenced and no job holds it, so
// no admission can bind it.
func IsSubmitTokenFenced(q dbExecer, token string) (bool, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return false, nil
	}
	var exists int
	err := q.QueryRow(`SELECT 1 FROM submit_token_fences f
		WHERE f.token = ? AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.id = f.bound_job_id AND j.submit_token = f.token)`, token).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
