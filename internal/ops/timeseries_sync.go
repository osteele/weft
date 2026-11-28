package ops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/session"
	"github.com/osteele/weft/internal/telemetryarchive"
)

// syncJobTimeseries reads the timeseries JSONL from a remote host and inserts
// new samples into the local job_timeseries table. For a terminal attempt
// whose stream is confirmed complete (readSSHStream), it relays the exact
// decoded bytes to R2 and prunes the rows only after the receipt is bound.
// An unconfirmed terminal stream is imported provisionally and reported.
func syncJobTimeseries(database *sql.DB, job *db.Job, timeout time.Duration) error {
	if job == nil {
		return nil
	}
	current, err := db.GetJobByID(database, job.ID)
	if err != nil {
		return fmt.Errorf("refresh job before timeseries sync: %w", err)
	}
	if current == nil {
		return nil
	}
	job = current
	terminal := db.IsTerminalStatus(job.Status) && job.LatestRunID != nil
	var runID int64
	if terminal {
		runID = *job.LatestRunID
		obj, objErr := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
		summary, summaryErr := db.GetTimeseriesSummaryByRun(database, runID)
		if objErr != nil {
			return objErr
		}
		if summaryErr != nil {
			return summaryErr
		}
		state, stateErr := db.GetTelemetryStreamState(database, runID, db.TimeseriesRawKind)
		if stateErr != nil {
			return stateErr
		}
		if state != nil && state.SettledAbsentAt != 0 || obj != nil && obj.Complete() && summary != nil {
			return nil
		}
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	spool, unconfirmed, err := readSSHStream(database, job, runID, db.TimeseriesRawKind, session.SimpleTimeseriesFile(job.ID), timeout, terminal)
	if errors.Is(err, errTelemetryStreamDeferred) || errors.Is(err, errTelemetryStreamAbsent) && !errors.Is(err, errTelemetryReadUnknown) {
		return nil
	}
	if err != nil {
		if errors.Is(err, errTelemetryReadUnknown) && errors.Is(err, errTelemetryStreamAbsent) && terminal {
			if _, deferErr := db.DeferTelemetryStreamAbsence(database, runID, db.TimeseriesRawKind, time.Now()); deferErr != nil {
				return errors.Join(err, deferErr)
			}
		}
		return fmt.Errorf("read timeseries: %w", err)
	}
	defer spool.Close()
	tenant := timeseriesTenant(job)
	if terminal && unconfirmed == nil {
		stream, err := telemetryarchive.DecodeTimeseries(spool)
		if err != nil {
			return fmt.Errorf("complete timeseries for job %d attempt %d retained on the host: %w", job.ID, runID, err)
		}
		if len(stream.Samples) == 0 {
			return nil
		}
		return archiveCompleteTimeseries(context.Background(), database, job.ID, runID, stream, tenant)
	}

	lastTS, err := db.GetTimeseriesLastTS(database, job.ID)
	if err != nil {
		return errors.Join(unconfirmed, fmt.Errorf("get last ts: %w", err))
	}
	samples, err := db.ParseTimeseriesJSONL(spool, lastTS, tenant, db.JSONLCheckpoint)
	if err != nil {
		return errors.Join(unconfirmed, fmt.Errorf("parse timeseries: %w", err))
	}
	if len(samples) > 0 {
		if err := db.InsertTimeseries(database, job.ID, samples); err != nil {
			return errors.Join(unconfirmed, err)
		}
		if job.LatestRunID != nil {
			if err := db.RefreshTimeseriesSummaryFromRows(database, job.ID, *job.LatestRunID); err != nil {
				return errors.Join(unconfirmed, err)
			}
		}
	}
	return unconfirmed
}

func timeseriesTenant(job *db.Job) string {
	if job.Backend == db.BackendVastai {
		return "single"
	}
	return "multi"
}

// archiveCompleteTimeseries imports an attempt's decoded complete stream into
// its own rows, then relays exactly the decoded bytes to R2 and finalizes.
// Without R2 the rows and summary remain in SQLite and the pending error says
// how to resume.
func archiveCompleteTimeseries(ctx context.Context, database *sql.DB, jobID, runID int64, stream *telemetryarchive.TimeseriesStream, tenant string) error {
	if tenant != "" {
		for i := range stream.Samples {
			stream.Samples[i].Tenant = tenant
		}
	}
	if err := db.InsertTimeseriesForRun(database, jobID, runID, stream.Samples); err != nil {
		return err
	}
	if err := db.RefreshTimeseriesSummaryFromRows(database, jobID, runID); err != nil {
		return err
	}
	store, err := openTelemetryObjectStore()
	if err != nil {
		return telemetryarchive.PendingError(jobID, runID, db.TimeseriesRawKind, err)
	}
	ctx, cancel := context.WithTimeout(ctx, telemetryPublishTimeout)
	defer cancel()
	return telemetryarchive.PublishTimeseries(ctx, database, store, jobID, runID, stream, tenant)
}
