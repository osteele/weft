package ops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
	"github.com/osteele/weft/internal/session"
	"github.com/osteele/weft/internal/telemetryarchive"
)

// telemetryPublishTimeout bounds one raw-stream relay to R2, and one SSH read
// of a terminal stream. It is separate from the SSH status timeout because a
// terminal stream can be tens of MB.
const telemetryPublishTimeout = 2 * time.Minute

// Host stream read failures are deferred briefly per physical attempt and
// source identity. Expiry is an explicit recovery wake; this cache never
// asserts that the stream is absent or complete.
const hostTelemetryRetryDelay = 30 * time.Second
const maxDeferredHostTelemetry = 512

var hostTelemetryNow = time.Now

type hostTelemetryDeferralKey struct {
	database            *sql.DB
	jobID, runID        int64
	host, path, receipt string
	terminal            bool
}

type hostTelemetryDeferral struct {
	first, retryAt time.Time
	err            error
}

var hostTelemetryDeferrals = struct {
	sync.Mutex
	entries map[hostTelemetryDeferralKey]hostTelemetryDeferral
}{entries: make(map[hostTelemetryDeferralKey]hostTelemetryDeferral)}

func hostTelemetryReceiptIdentity(obj *db.RawTelemetryObject) string {
	if obj == nil {
		return ""
	}
	return fmt.Sprintf("%s|%s|%d|%s|%s|%d", obj.R2Key, obj.SHA256, obj.SizeBytes, obj.ETag, obj.StoredPath, obj.ConfirmedAt)
}

func deferredHostTelemetry(key hostTelemetryDeferralKey, now time.Time) error {
	hostTelemetryDeferrals.Lock()
	defer hostTelemetryDeferrals.Unlock()
	for k, v := range hostTelemetryDeferrals.entries {
		if !now.Before(v.retryAt) {
			delete(hostTelemetryDeferrals.entries, k)
		}
	}
	state, ok := hostTelemetryDeferrals.entries[key]
	if !ok || !now.Before(state.retryAt) {
		return nil
	}
	return fmt.Errorf("host telemetry deferred for attempt %d (reason: %w; age: %s; retry after: %s)", key.runID, state.err, now.Sub(state.first).Round(time.Second), state.retryAt.Format(time.RFC3339))
}

func deferHostTelemetry(key hostTelemetryDeferralKey, err error, now time.Time) {
	hostTelemetryDeferrals.Lock()
	defer hostTelemetryDeferrals.Unlock()
	if hostTelemetryDeferrals.entries == nil {
		hostTelemetryDeferrals.entries = make(map[hostTelemetryDeferralKey]hostTelemetryDeferral)
	}
	if old, ok := hostTelemetryDeferrals.entries[key]; ok && now.Before(old.retryAt) {
		return
	}
	if len(hostTelemetryDeferrals.entries) >= maxDeferredHostTelemetry {
		for k := range hostTelemetryDeferrals.entries {
			delete(hostTelemetryDeferrals.entries, k)
			break
		}
	}
	hostTelemetryDeferrals.entries[key] = hostTelemetryDeferral{first: now, retryAt: now.Add(hostTelemetryRetryDelay), err: err}
}

// newTelemetryObjectStore opens the R2 store that holds durable raw
// telemetry. Without it terminal raw telemetry stays in SQLite, pending.
var newTelemetryObjectStore = func() (telemetryarchive.ObjectStore, error) {
	client, err := defaultR2Client()
	if err != nil {
		return nil, err
	}
	return client, nil
}

func openTelemetryObjectStore() (telemetryarchive.ObjectStore, error) {
	store, err := newTelemetryObjectStore()
	if err != nil {
		return nil, fmt.Errorf("%w: R2 unavailable: %v", telemetryarchive.ErrPublicationUnverified, err)
	}
	return store, nil
}

// publishCompleteHostTelemetry relays a decoded complete host-observation
// stream to its canonical R2 key and returns the verified receipt.
func publishCompleteHostTelemetry(ctx context.Context, jobID, runID int64, stream *telemetryarchive.HostStream) (telemetryarchive.Receipt, error) {
	store, err := openTelemetryObjectStore()
	if err != nil {
		return telemetryarchive.Receipt{}, telemetryarchive.PendingError(jobID, runID, db.HostTelemetryRawKind, err)
	}
	ctx, cancel := context.WithTimeout(ctx, telemetryPublishTimeout)
	defer cancel()
	return telemetryarchive.PublishHost(ctx, store, jobID, runID, stream)
}

// importCompleteHostTelemetry imports a decoded complete stream and
// finalizes it only with a verified R2 receipt for exactly its bytes. On
// publication failure the observations are still imported and retained
// relationally, and the failure is returned.
func importCompleteHostTelemetry(ctx context.Context, database *sql.DB, jobID, runID int64, stream *telemetryarchive.HostStream) error {
	receipt, pubErr := publishCompleteHostTelemetry(ctx, jobID, runID, stream)
	if pubErr != nil {
		if err := importHostSamples(database, jobID, runID, stream.Samples); err != nil {
			return errors.Join(pubErr, err)
		}
		return pubErr
	}
	return importJobHostTelemetry(ctx, database, jobID, runID, stream, &receipt)
}

// syncJobHostTelemetry imports the independent host-observation stream. Its
// failures are reported to the caller but never affect GPU telemetry import.
// Only a terminal attempt's confirmed-complete stream (readSSHStream) is
// archived; anything else stays a provisional relational checkpoint.
// Current job tags do not establish a historical attempt's collector policy;
// an unreadable or absent legacy stream remains explicitly unconfirmed.
func syncJobHostTelemetry(database *sql.DB, job *db.Job, timeout time.Duration) error {
	if job == nil || job.LatestRunID == nil {
		return nil
	}
	current, err := db.GetJobByID(database, job.ID)
	if err != nil {
		return fmt.Errorf("refresh job before host telemetry sync: %w", err)
	}
	if current == nil || current.LatestRunID == nil {
		return nil
	}
	job = current
	runID := *job.LatestRunID
	terminal := db.IsTerminalStatus(job.Status)
	receiptIdentity := ""
	if terminal {
		obj, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind)
		if err != nil {
			return err
		}
		state, stateErr := db.GetTelemetryStreamState(database, runID, db.HostTelemetryRawKind)
		if stateErr != nil {
			return stateErr
		}
		if state != nil && state.SettledAbsentAt != 0 || obj != nil && obj.Complete() {
			return nil
		}
		receiptIdentity = hostTelemetryReceiptIdentity(obj)
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	path := session.SimpleHostTelemetryFile(job.ID)
	deferKey := hostTelemetryDeferralKey{database: database, jobID: job.ID, runID: runID, host: job.Host, path: path, terminal: terminal, receipt: receiptIdentity}
	now := hostTelemetryNow()
	if err := deferredHostTelemetry(deferKey, now); err != nil {
		return err
	}
	spool, unconfirmed, err := readSSHStream(database, job, runID, db.HostTelemetryRawKind, path, timeout, terminal)
	if errors.Is(err, errTelemetryStreamDeferred) || errors.Is(err, errTelemetryStreamAbsent) && !errors.Is(err, errTelemetryReadUnknown) {
		return nil
	}
	if err != nil {
		if errors.Is(err, errTelemetryReadUnknown) && errors.Is(err, errTelemetryStreamAbsent) && terminal {
			if _, deferErr := db.DeferTelemetryStreamAbsence(database, runID, db.HostTelemetryRawKind, time.Now()); deferErr != nil {
				return errors.Join(err, deferErr)
			}
		}
		if errors.Is(err, errTelemetryReadUnknown) {
			deferHostTelemetry(deferKey, err, hostTelemetryNow())
		}
		return fmt.Errorf("read host telemetry: %w", err)
	}
	hostTelemetryDeferrals.Lock()
	delete(hostTelemetryDeferrals.entries, deferKey)
	hostTelemetryDeferrals.Unlock()
	defer spool.Close()
	if terminal && unconfirmed == nil {
		stream, err := telemetryarchive.DecodeHost(spool)
		if err != nil {
			return fmt.Errorf("complete host telemetry for job %d attempt %d retained on the host: %w", job.ID, runID, err)
		}
		if len(stream.Samples) == 0 {
			return nil
		}
		return importCompleteHostTelemetry(context.Background(), database, job.ID, runID, stream)
	}
	samples, err := hosttelemetry.ParseJSONL(spool)
	if err != nil {
		return errors.Join(unconfirmed, fmt.Errorf("parse host telemetry: %w", err))
	}
	if len(samples) == 0 {
		return unconfirmed
	}
	return errors.Join(unconfirmed, importHostSamples(database, job.ID, runID, samples))
}

// importHostSamples uses record counts rather than wall-clock timestamps as
// the cursor for an append-only attempt stream.
func importHostSamples(database *sql.DB, jobID, runID int64, samples []hosttelemetry.Sample) error {
	rollup, err := db.GetHostTelemetryRollup(database, runID)
	if err != nil {
		return fmt.Errorf("get host telemetry cursor: %w", err)
	}
	imported := 0
	if rollup != nil {
		imported = rollup.SampleCount
	}
	if imported > len(samples) {
		return fmt.Errorf("host telemetry snapshot regressed from %d to %d records", imported, len(samples))
	}
	// The stream is append-only. Wall timestamps are not a watermark: the
	// wall clock can move backwards while monotonic collection continues.
	if imported < len(samples) {
		if err := db.InsertHostTelemetrySamples(database, jobID, runID, samples[imported:]); err != nil {
			return fmt.Errorf("insert host telemetry: %w", err)
		}
	}
	return nil
}

// importJobHostTelemetry imports a decoded stream's observations. A non-nil
// receipt proves the complete stream is durable in R2 and finalizes the
// attempt.
func importJobHostTelemetry(ctx context.Context, database *sql.DB, jobID, runID int64, stream *telemetryarchive.HostStream, receipt *telemetryarchive.Receipt) error {
	if err := importHostSamples(database, jobID, runID, stream.Samples); err != nil {
		return err
	}
	if receipt != nil {
		if err := telemetryarchive.FinalizeHost(ctx, database, jobID, runID, stream, *receipt); err != nil {
			return fmt.Errorf("archive host telemetry: %w", err)
		}
	}
	return nil
}

// syncJobTelemetry reads richer telemetry JSONL from a remote host and imports
// any new samples into the local telemetry tables. For a terminal attempt
// whose stream is confirmed complete (readSSHStream) it relays the producer's
// exact bytes to R2 and prunes the relational samples only after the receipt
// is bound; on any publication failure the samples stay in SQLite and the
// error says how to resume. An unconfirmed terminal stream is imported
// provisionally and reported.
func syncJobTelemetry(database *sql.DB, job *db.Job, timeout time.Duration) error {
	if job == nil {
		return nil
	}
	current, err := db.GetJobByID(database, job.ID)
	if err != nil {
		return fmt.Errorf("refresh job before telemetry sync: %w", err)
	}
	if current == nil {
		return nil
	}
	job = current
	terminal := db.IsTerminalStatus(job.Status) && job.LatestRunID != nil
	var runID int64
	if terminal {
		runID = *job.LatestRunID
		obj, objErr := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
		rollup, rollupErr := db.GetRichTelemetryRollup(database, runID)
		if objErr != nil {
			return objErr
		}
		if rollupErr != nil {
			return rollupErr
		}
		state, stateErr := db.GetTelemetryStreamState(database, runID, db.TelemetryRawKind)
		if stateErr != nil {
			return stateErr
		}
		if state != nil && state.SettledAbsentAt != 0 || obj != nil && obj.Complete() && rollup != nil {
			return nil
		}
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	spool, unconfirmed, err := readSSHStream(database, job, runID, db.TelemetryRawKind, session.SimpleTelemetryFile(job.ID), timeout, terminal)
	if errors.Is(err, errTelemetryStreamDeferred) || errors.Is(err, errTelemetryStreamAbsent) && !errors.Is(err, errTelemetryReadUnknown) {
		return nil
	}
	if err != nil {
		if errors.Is(err, errTelemetryReadUnknown) && errors.Is(err, errTelemetryStreamAbsent) && terminal {
			if _, deferErr := db.DeferTelemetryStreamAbsence(database, runID, db.TelemetryRawKind, time.Now()); deferErr != nil {
				return errors.Join(err, deferErr)
			}
		}
		return fmt.Errorf("read telemetry: %w", err)
	}
	defer spool.Close()
	if terminal && unconfirmed == nil {
		stream, err := telemetryarchive.DecodeRich(spool)
		if err != nil {
			return fmt.Errorf("complete telemetry for job %d attempt %d retained on the host: %w", job.ID, runID, err)
		}
		if len(stream.Samples) == 0 {
			return nil
		}
		return archiveCompleteRichTelemetry(context.Background(), database, job.ID, runID, stream)
	}

	lastTS, err := db.GetTelemetryLastTS(database, job.ID)
	if err != nil {
		return errors.Join(unconfirmed, fmt.Errorf("get telemetry last ts: %w", err))
	}
	samples, err := db.ParseTelemetrySamplesJSONL(spool, lastTS, db.JSONLCheckpoint)
	if err != nil {
		return errors.Join(unconfirmed, fmt.Errorf("parse telemetry: %w", err))
	}
	if len(samples) > 0 {
		if err := db.InsertTelemetrySamples(database, job.ID, samples); err != nil {
			return errors.Join(unconfirmed, fmt.Errorf("insert telemetry: %w", err))
		}
		if err := db.RefreshJobTelemetrySummary(database, job.ID); err != nil {
			return errors.Join(unconfirmed, fmt.Errorf("refresh telemetry summary: %w", err))
		}
	}
	if err := upsertTelemetryPhaseMetrics(database, job, samples); err != nil {
		return errors.Join(unconfirmed, fmt.Errorf("upsert telemetry phase metrics: %w", err))
	}
	return unconfirmed
}

// archiveCompleteRichTelemetry imports an attempt's decoded complete stream
// into its own rows, then relays exactly the decoded bytes to R2 and
// finalizes. Without R2 the rows and summary remain in SQLite and the pending
// error says how to resume. The caller has confirmed runID is the job's
// latest attempt, which RefreshJobTelemetrySummary summarizes.
func archiveCompleteRichTelemetry(ctx context.Context, database *sql.DB, jobID, runID int64, stream *telemetryarchive.RichStream) error {
	if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, stream.Samples); err != nil {
		return fmt.Errorf("insert telemetry: %w", err)
	}
	if err := db.RefreshJobTelemetrySummary(database, jobID); err != nil {
		return fmt.Errorf("refresh telemetry summary: %w", err)
	}
	store, err := openTelemetryObjectStore()
	if err != nil {
		return telemetryarchive.PendingError(jobID, runID, db.TelemetryRawKind, err)
	}
	ctx, cancel := context.WithTimeout(ctx, telemetryPublishTimeout)
	defer cancel()
	if err := telemetryarchive.PublishRich(ctx, database, store, jobID, runID, stream); err != nil {
		return fmt.Errorf("archive telemetry: %w", err)
	}
	return nil
}

func upsertTelemetryPhaseMetrics(database *sql.DB, job *db.Job, samples []db.TelemetrySample) error {
	if database == nil || job == nil || len(samples) == 0 {
		return nil
	}
	var peakMem int
	var utilSum float64
	var utilCount int
	var peakUtil int
	for _, sample := range samples {
		for _, gpu := range sample.GPUs {
			if gpu.GPUMemUsedMiB > peakMem {
				peakMem = gpu.GPUMemUsedMiB
			}
			if gpu.GPUUtilPct != nil {
				utilSum += *gpu.GPUUtilPct
				utilCount++
				if int(*gpu.GPUUtilPct) > peakUtil {
					peakUtil = int(*gpu.GPUUtilPct)
				}
			}
		}
	}
	t := &db.JobPhaseTimings{JobID: job.ID}
	if peakMem > 0 {
		t.PeakGPUMemMiB = &peakMem
	}
	if utilCount > 0 {
		mean := int(utilSum / float64(utilCount))
		t.MeanGPUUtil = &mean
	}
	if peakUtil > 0 {
		t.PeakGPUUtil = &peakUtil
	}
	if t.PeakGPUMemMiB == nil && t.MeanGPUUtil == nil && t.PeakGPUUtil == nil {
		return nil
	}
	return db.UpsertJobPhaseTimings(database, t)
}
