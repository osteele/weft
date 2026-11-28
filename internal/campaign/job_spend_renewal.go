package campaign

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/aws/smithy-go"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/jobspend"
	"github.com/osteele/weft/internal/r2"
	"log/slog"
	"time"
)

// Production uses the same R2 client as other reconciliation; tests can
// isolate object transport without mocking database accounting.
type spendTransport interface {
	get(context.Context, string) ([]byte, error)
	put(context.Context, string, []byte) error
}
type r2SpendTransport struct{ client *r2.Client }

func (t r2SpendTransport) get(ctx context.Context, key string) ([]byte, error) {
	return t.client.GetObject(ctx, key)
}
func (t r2SpendTransport) put(ctx context.Context, key string, b []byte) error {
	return t.client.PutObject(ctx, key, bytes.NewReader(b), "application/json")
}

const (
	jobSpendRenewalInterval   = time.Second
	jobSpendRenewalPassBudget = 5 * time.Second
)

// RunJobSpendRenewals services committed funding independently of provider
// reconciliation. It returns after cancellation and any in-flight pass drains.
func RunJobSpendRenewals(ctx context.Context, database *sql.DB, objects *r2.Client) {
	ticker := time.NewTicker(jobSpendRenewalInterval)
	defer ticker.Stop()
	runJobSpendRenewalLoop(ctx, database, r2SpendTransport{objects}, ticker.C)
}

func runJobSpendRenewalLoop(ctx context.Context, database *sql.DB, objects spendTransport, ticks <-chan time.Time) {
	for {
		if ctx.Err() != nil {
			return
		}
		passCtx, cancel := context.WithTimeout(ctx, jobSpendRenewalPassBudget)
		err := reconcileJobSpendRenewalsWithTransport(passCtx, database, objects)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Error("job rental renewal service failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ticks:
			if !ok {
				return
			}
		}
	}
}
func missingSpendObject(err error) bool {
	var api smithy.APIError
	return errors.As(err, &api) && (api.ErrorCode() == "NoSuchKey" || api.ErrorCode() == "NotFound" || api.ErrorCode() == "404")
}
func reconcileJobSpendRenewalsWithTransport(ctx context.Context, database *sql.DB, objects spendTransport) error {
	rows, err := database.QueryContext(ctx, `SELECT c.job_id,c.attempt_id,c.grant_json,COALESCE(a.launch_id,t.launch_id),l.status
 FROM job_rental_accounting c JOIN job_attempts a ON a.id=c.attempt_id AND a.job_id=c.job_id
 LEFT JOIN execution_targets t ON t.id=a.target_id
 JOIN launches l ON l.id=COALESCE(a.launch_id,t.launch_id)
 WHERE c.settled=0 AND c.grant_json IS NOT NULL AND (a.launch_id IS NULL OR t.launch_id IS NULL OR a.launch_id=t.launch_id)
 AND l.status IN ('running','starting','launching')`)
	if err != nil {
		return err
	}
	type candidate struct {
		job, attempt, launch int64
		raw, status          string
	}
	var all []candidate
	for rows.Next() {
		var c candidate
		if err = rows.Scan(&c.job, &c.attempt, &c.raw, &c.launch, &c.status); err != nil {
			rows.Close()
			return err
		}
		all = append(all, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, c := range all {
		var g jobspend.Grant
		if err = json.Unmarshal([]byte(c.raw), &g); err != nil || g.Validate() != nil || g.JobID != c.job || g.AttemptID != c.attempt || g.CapMicros == nil {
			slog.Error("job rental renewal invalid persisted scope", "job", c.job, "attempt", c.attempt)
			continue
		}
		key := jobspend.RenewalKey(c.job, c.attempt)
		data, e := objects.get(ctx, key)
		if e != nil {
			if !missingSpendObject(e) {
				slog.Error("job rental renewal transport failed", "job", c.job, "attempt", c.attempt, "error", e)
			}
			continue
		}
		var req jobspend.RenewalRequest
		if e = json.Unmarshal(data, &req); e != nil {
			slog.Error("malformed job rental renewal", "job", c.job, "attempt", c.attempt, "error", e)
			continue
		}
		if e = req.Validate(); e != nil || req.Grant.JobID != c.job || req.Grant.AttemptID != c.attempt {
			slog.Error("foreign job rental renewal", "job", c.job, "attempt", c.attempt, "error", e)
			continue
		}
		// Recheck physical custody after object IO. Renew validates the recorded
		// generation itself, atomically against other controllers and attempts.
		var custody int64
		e = database.QueryRowContext(ctx, `SELECT COALESCE(a.launch_id,t.launch_id) FROM job_attempts a LEFT JOIN execution_targets t ON t.id=a.target_id
   WHERE a.id=? AND a.job_id=? AND (a.launch_id IS NULL OR t.launch_id IS NULL OR a.launch_id=t.launch_id)`, c.attempt, c.job).Scan(&custody)
		if e != nil || custody != c.launch {
			slog.Error("job rental renewal custody changed", "job", c.job, "attempt", c.attempt, "error", e)
			continue
		}
		funded, e := db.RenewJobRentalSpend(database, &req)
		if e != nil {
			reason, policy := db.JobRentalSpendRefusalReason(e)
			if !policy {
				slog.Error("job rental renewal DB failed", "job", c.job, "attempt", c.attempt, "error", e)
			} else {
				slog.Info("job rental renewal held", "job", c.job, "attempt", c.attempt, "reason", reason)
			}
			continue
		}
		if funded == nil {
			slog.Error("nil committed renewal authority", "job", c.job, "attempt", c.attempt)
			continue
		}
		encoded, e := json.Marshal(funded)
		if e != nil {
			return e
		}
		if e = objects.put(ctx, jobspend.GrantKey(c.job, c.attempt), encoded); e != nil {
			slog.Error("committed job rental grant publication failed", "job", c.job, "attempt", c.attempt, "error", e)
		}
	}
	return nil
}
