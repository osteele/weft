package db

import "database/sql"

// RetryTimeAuthorization records the operator's exact-attempt authorization.
// Active is resolved against current canonical lifecycle state at read time.
type RetryTimeAuthorization struct {
	JobID        int64  `json:"job_id"`
	AttemptID    int64  `json:"attempt_id"`
	AuthorizedAt int64  `json:"authorized_at"`
	Reason       string `json:"reason"`
	Active       bool   `json:"active"`
}

func ListRetryTimeAuthorizations(database *sql.DB, jobID int64) ([]RetryTimeAuthorization, error) {
	rows, err := database.Query(`SELECT job_id, attempt_id, authorized_at, reason FROM retry_time_authorizations WHERE job_id = ? ORDER BY attempt_id`, jobID)
	if err != nil {
		return nil, err
	}
	result := make([]RetryTimeAuthorization, 0)
	for rows.Next() {
		var entry RetryTimeAuthorization
		if err := rows.Scan(&entry.JobID, &entry.AttemptID, &entry.AuthorizedAt, &entry.Reason); err != nil {
			rows.Close()
			return nil, err
		}
		result = append(result, entry)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	for i := range result {
		result[i].Active, err = HasRetryTimeAuthorization(database, jobID, result[i].AttemptID)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}
