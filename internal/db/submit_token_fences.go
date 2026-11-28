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

// SubmitTokenState is the ledger state of a submit token read as one snapshot:
// Found reports whether a job currently holds the token (JobID then names it),
// Fenced whether the token is fenced with no live holder, so no admission can
// ever bind it again.
type SubmitTokenState struct {
	JobID  int64
	Found  bool
	Fenced bool
}

// LookupSubmitTokenState answers "does a job hold this token" and "is the
// token fenced" in a single statement. The two answers decide what a caller
// may conclude about an idempotency key, and asking them as separate queries
// let an admission that recorded its job and fenced the key in between be
// reported as absent and unfenced — a stale negative for a key that had just
// become permanently spoken for. One statement reads one snapshot, so Found
// and Fenced always describe the same instant of the ledger. The fenced
// predicate is the one IsSubmitTokenFenced applies: a fence whose holder
// still lives leaves the key bound, not fenced.
func LookupSubmitTokenState(q dbExecer, token string) (SubmitTokenState, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return SubmitTokenState{}, nil
	}
	var (
		holder sql.NullInt64
		fenced int
	)
	err := q.QueryRow(`SELECT
		(SELECT id FROM jobs WHERE submit_token = ? LIMIT 1),
		EXISTS(SELECT 1 FROM submit_token_fences f
			WHERE f.token = ?
			  AND NOT EXISTS (SELECT 1 FROM jobs j
					WHERE j.id = f.bound_job_id AND j.submit_token = ?))`,
		token, token, token).Scan(&holder, &fenced)
	if err != nil {
		return SubmitTokenState{}, err
	}
	return SubmitTokenState{JobID: holder.Int64, Found: holder.Valid, Fenced: fenced != 0}, nil
}
