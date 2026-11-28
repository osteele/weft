package ops

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/session"
	"github.com/osteele/weft/internal/telemetryarchive"
)

// useTelemetryStore routes raw telemetry publication to an in-memory R2.
func useTelemetryStore(t *testing.T, store telemetryarchive.ObjectStore) {
	t.Helper()
	previous := newTelemetryObjectStore
	newTelemetryObjectStore = func() (telemetryarchive.ObjectStore, error) { return store, nil }
	t.Cleanup(func() { newTelemetryObjectStore = previous })
}

// serveRemoteTelemetry simulates the SSH boundary: content(path) is what the
// host's producer file at path currently holds. "" means confirmed absence
// (the remote existence probe exits with status 3); other read failures need
// an explicit error from serveRemoteTelemetryWithError.
func serveRemoteTelemetry(t *testing.T, content func(host, path string) string) {
	serveRemoteTelemetryWithError(t, func(host, path string) (string, error) {
		data := content(host, path)
		if data == "" {
			return "", fmt.Errorf("exit status 3: %s is absent", path)
		}
		return data, nil
	})
}

func serveRemoteTelemetryWithError(t *testing.T, content func(host, path string) (string, error)) {
	t.Helper()
	previous := streamTelemetrySSH
	streamTelemetrySSH = func(_ context.Context, host, command string, w io.Writer) error {
		path := remotePathFromCatCommand(t, command)
		data, err := content(host, path)
		if err != nil {
			return err
		}
		_, err = io.WriteString(w, data)
		return err
	}
	t.Cleanup(func() { streamTelemetrySSH = previous })
}

// remotePathFromCatCommand recovers the session path from the remote
// `cat -- "$HOME"/'rest'` command, undoing its quoting.
func remotePathFromCatCommand(t *testing.T, command string) string {
	t.Helper()
	probe, ok := strings.CutPrefix(command, "[ -e ")
	if !ok {
		t.Fatalf("unexpected raw-stream command %q", command)
	}
	arg, _, ok := strings.Cut(probe, " ] || exit 3; cat -- ")
	if !ok {
		t.Fatalf("unexpected raw-stream command %q", command)
	}
	prefix := ""
	if rest, ok := strings.CutPrefix(arg, `"$HOME"/`); ok {
		prefix, arg = "~/", rest
	}
	if len(arg) < 2 || arg[0] != '\'' || arg[len(arg)-1] != '\'' {
		t.Fatalf("unquoted remote path in %q", command)
	}
	return prefix + strings.ReplaceAll(arg[1:len(arg)-1], `'\''`, "'")
}

// reportCompletion simulates the queue runner's completion record for one
// exact attempt.
func reportCompletion(t *testing.T, runID int64) {
	t.Helper()
	t.Cleanup(setQueueRemoteClientForTesting(mockQueueRemote{
		completionRecord: fmt.Sprintf(`{"run_id":%d,"exit_code":0}`, runID),
	}))
}

// sshAttempt records a running attempt of a job whose runner collects every
// raw stream (host telemetry is enabled by tag, as the runner's policy
// requires) and returns a snapshot taken while it was running.
func sshAttempt(t *testing.T, database *sql.DB) (int64, int64, *db.Job) {
	t.Helper()
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "work", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobTags(database, jobID, []string{"host-telemetry"}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("running job = %+v, %v", job, err)
	}
	return jobID, *job.LatestRunID, job
}

// assertNoClientDataCopy fails if raw telemetry was written under the
// client data root, which is not a durability tier.
func assertNoClientDataCopy(t *testing.T, dataRoot string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dataRoot, "weft", "artifacts", "system")); !os.IsNotExist(err) {
		t.Fatalf("raw telemetry was written to the client data root: %v", err)
	}
}

// isolateSpools points temporary spools at an empty directory and fails if
// any spool outlives the call that created it.
func isolateSpools(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Cleanup(func() {
		if left, err := filepath.Glob(filepath.Join(dir, "weft-telemetry-*")); err != nil || len(left) != 0 {
			t.Errorf("telemetry spools left behind: %v, %v", left, err)
		}
	})
}

func TestSyncJobTimeseriesRelaysToR2BeforePruning(t *testing.T) {
	dataRoot := t.TempDir()
	t.Setenv("XDG_DATA_HOME", dataRoot)
	isolateSpools(t)
	database := db.SetupTestDB(t)
	jobID, runID, staleJob := sshAttempt(t, database)
	if err := db.InsertTimeseries(database, jobID, []db.TimeseriesSample{{Ts: 10, CPUPct: 25}}); err != nil {
		t.Fatal(err)
	}
	if err := db.RefreshTimeseriesSummaryFromRows(database, jobID, runID); err != nil {
		t.Fatal(err)
	}
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}

	producer := "{\"ts\":10,\"cpu_pct\":25}\n"
	serveRemoteTelemetry(t, func(_, path string) string {
		if path == session.SimpleTimeseriesFile(jobID) {
			return producer
		}
		return ""
	})
	reportCompletion(t, runID)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)

	if err := syncJobTimeseries(database, staleJob, time.Second); err != nil {
		t.Fatalf("sync terminal timeseries: %v", err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("timeseries rows after archival = %v, %v", rows, err)
	}
	key := r2keys.JobAttemptRawTimeseries(jobID, runID)
	if remote, ok := store.Object(key); !ok || string(remote) != producer {
		t.Fatalf("R2 holds %q at %s, want the producer's exact bytes", remote, key)
	}
	if object, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil || object == nil || !object.Durable() || object.R2Key != key {
		t.Fatalf("timeseries receipt = %+v, %v", object, err)
	}
	assertNoClientDataCopy(t, dataRoot)
}

func TestSyncJobTimeseriesKeepsRowsPendingWhenR2IsUnavailable(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	serveRemoteTelemetry(t, func(_, path string) string {
		if path == session.SimpleTimeseriesFile(jobID) {
			return "{\"ts\":10,\"cpu_pct\":25}\n{\"ts\":11,\"cpu_pct\":30}\n"
		}
		return ""
	})
	reportCompletion(t, runID)
	previousStore := newTelemetryObjectStore
	newTelemetryObjectStore = func() (telemetryarchive.ObjectStore, error) { return nil, errors.New("R2 not configured") }
	t.Cleanup(func() { newTelemetryObjectStore = previousStore })

	err := syncJobTimeseries(database, job, time.Second)
	if !errors.Is(err, telemetryarchive.ErrPublicationUnverified) || !strings.Contains(err.Error(), "archive-telemetry") {
		t.Fatalf("sync without R2 = %v, want an actionable pending error", err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("relational samples after failed relay = %v, %v", rows, err)
	}
	if object, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil || object != nil {
		t.Fatalf("receipt without R2 = %+v, %v", object, err)
	}
}

func TestSyncJobTelemetryRelaysToR2BeforePruning(t *testing.T) {
	dataRoot := t.TempDir()
	t.Setenv("XDG_DATA_HOME", dataRoot)
	database := db.SetupTestDB(t)
	jobID, runID, staleJob := sshAttempt(t, database)
	if err := db.InsertTelemetrySamples(database, jobID, []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}}); err != nil {
		t.Fatal(err)
	}
	if err := db.RefreshJobTelemetrySummary(database, jobID); err != nil {
		t.Fatal(err)
	}
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}

	producer := "{\"ts\":10,\"elapsed_s\":1,\"proc_rss_kb\":42}\n"
	serveRemoteTelemetry(t, func(_, path string) string {
		if path == session.SimpleTelemetryFile(jobID) {
			return producer
		}
		return ""
	})
	reportCompletion(t, runID)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)

	if err := syncJobTelemetry(database, staleJob, time.Second); err != nil {
		t.Fatalf("sync terminal telemetry: %v", err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("telemetry rows after archival = %v, %v", rows, err)
	}
	key := r2keys.JobAttemptRawTelemetry(jobID, runID)
	if remote, ok := store.Object(key); !ok || string(remote) != producer {
		t.Fatalf("R2 holds %q at %s", remote, key)
	}
	if object, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind); err != nil || object == nil || !object.Durable() {
		t.Fatalf("telemetry receipt = %+v, %v", object, err)
	}
	assertNoClientDataCopy(t, dataRoot)
}

func TestSyncJobTelemetryKeepsRowsWhenUploadIsCorrupted(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	serveRemoteTelemetry(t, func(_, path string) string {
		if path == session.SimpleTelemetryFile(jobID) {
			return "{\"ts\":10,\"elapsed_s\":1,\"proc_rss_kb\":42}\n"
		}
		return ""
	})
	reportCompletion(t, runID)
	store := telemetryarchive.NewMemoryStore()
	store.CorruptOnPut = true
	useTelemetryStore(t, store)

	if err := syncJobTelemetry(database, job, time.Second); !errors.Is(err, telemetryarchive.ErrPublicationUnverified) {
		t.Fatalf("corrupted upload = %v, want unverified publication", err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 1 {
		t.Fatalf("last relational copy after corrupted upload = %v, %v", rows, err)
	}
	if object, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind); err != nil || object != nil {
		t.Fatalf("receipt after corrupted upload = %+v, %v", object, err)
	}
}

const hostLine = "{\"version\":1,\"ts\":1700000000,\"ts_unix_nano\":1700000000000000000,\"elapsed_s\":1,\"elapsed_clock\":\"monotonic\",\"collection_duration_s\":0.01,\"host\":{},\"cgroup\":{},\"processes\":{},\"observations\":[{\"source\":\"test\",\"scope\":\"host\",\"status\":\"observed\"}]}\n"

func TestSyncJobHostTelemetryArchivesIndependentlyOfRichTelemetry(t *testing.T) {
	dataRoot := t.TempDir()
	t.Setenv("XDG_DATA_HOME", dataRoot)
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	serveRemoteTelemetry(t, func(host, path string) string {
		if host != "host-alpha" {
			t.Fatalf("host telemetry SSH target = %q", host)
		}
		if path == session.SimpleHostTelemetryFile(jobID) {
			return hostLine
		}
		return ""
	})
	reportCompletion(t, runID)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)

	if err := syncJobHostTelemetry(database, job, time.Second); err != nil {
		t.Fatalf("sync terminal host telemetry: %v", err)
	}
	if rows, err := db.GetHostTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("host telemetry rows after archival = %v, %v", rows, err)
	}
	if object, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind); err != nil || object == nil || object.SizeBytes != int64(len(hostLine)) || !object.Durable() {
		t.Fatalf("host telemetry receipt = %+v, %v", object, err)
	}
	if remote, ok := store.Object(r2keys.JobAttemptRawHostTelemetry(jobID, runID)); !ok || !bytes.Equal(remote, []byte(hostLine)) {
		t.Fatalf("host R2 object = %q", remote)
	}
	assertNoClientDataCopy(t, dataRoot)
}

func TestHostTelemetryDefersUnknownReadPerAttemptAndRecoversAtExpiry(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	reportCompletion(t, runID)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)
	rich := "{\"ts\":10,\"elapsed_s\":1,\"proc_rss_kb\":42}\n"
	now := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	previousClock := hostTelemetryNow
	hostTelemetryNow = func() time.Time { return now }
	t.Cleanup(func() { hostTelemetryNow = previousClock })
	reads := 0
	serveRemoteTelemetryWithError(t, func(_, path string) (string, error) {
		if path == session.SimpleTelemetryFile(jobID) {
			return rich, nil
		}
		if path != session.SimpleHostTelemetryFile(jobID) {
			return "", fmt.Errorf("exit status 3: %s is absent", path)
		}
		reads++
		if reads == 1 {
			now = now.Add(time.Minute)
			return "", errors.New("permission denied")
		}
		return hostLine, nil
	})
	first := syncJobHostTelemetry(database, job, time.Second)
	if !errors.Is(first, errTelemetryReadUnknown) {
		t.Fatalf("first read = %v", first)
	}
	// The retry floor starts when the failed read returns, even if the read
	// outlasts the entire delay. Its error identity survives the cached result.
	second := syncJobHostTelemetry(database, job, time.Second)
	if !errors.Is(second, errTelemetryReadUnknown) || reads != 1 {
		t.Fatalf("deferred read = %v, host reads=%d", second, reads)
	}
	if err := syncJobTelemetry(database, job, time.Second); err != nil {
		t.Fatalf("independent telemetry while host is deferred: %v", err)
	}
	if remote, ok := store.Object(r2keys.JobAttemptRawTelemetry(jobID, runID)); !ok || string(remote) != rich {
		t.Fatalf("independent telemetry custody = %q, present=%v", remote, ok)
	}
	if rows, err := db.GetHostTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("unknown read fabricated samples: %v, %v", rows, err)
	}
	if obj, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind); err != nil || obj != nil {
		t.Fatalf("unknown read fabricated receipt: %+v, %v", obj, err)
	}
	now = now.Add(hostTelemetryRetryDelay)
	if err := syncJobHostTelemetry(database, job, time.Second); err != nil {
		t.Fatalf("recovery read: %v", err)
	}
	if reads != 2 {
		t.Fatalf("reads after expiry = %d, want 2", reads)
	}
	if remote, ok := store.Object(r2keys.JobAttemptRawHostTelemetry(jobID, runID)); !ok || string(remote) != hostLine {
		t.Fatalf("recovered host telemetry custody = %q, present=%v", remote, ok)
	}
}

func TestHostTelemetryDeferralDoesNotCrossDatabaseOwnership(t *testing.T) {
	firstDB, secondDB := db.SetupTestDB(t), db.SetupTestDB(t)
	firstID, firstRun, firstJob := sshAttempt(t, firstDB)
	secondID, secondRun, secondJob := sshAttempt(t, secondDB)
	if firstID != secondID || firstRun != secondRun || firstJob.Host != secondJob.Host {
		t.Fatal("fixture does not exercise colliding physical-attempt identifiers")
	}
	reads := 0
	serveRemoteTelemetry(t, func(_, path string) string {
		if path != session.SimpleHostTelemetryFile(firstID) {
			return ""
		}
		reads++
		if reads == 1 {
			return ""
		}
		return hostLine
	})
	if err := syncJobHostTelemetry(firstDB, firstJob, time.Second); !errors.Is(err, errTelemetryReadUnknown) {
		t.Fatalf("first database read = %v", err)
	}
	if err := syncJobHostTelemetry(secondDB, secondJob, time.Second); err != nil {
		t.Fatalf("independent database read was deferred: %v", err)
	}
	if rows, err := db.GetHostTelemetryByRun(secondDB, secondRun); err != nil || len(rows) != 1 {
		t.Fatalf("independent database observations = %v, %v", rows, err)
	}
}

func TestSyncJobHostTelemetryKeepsObservationsWhenPublicationFails(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	raw := "{\"version\":1,\"ts\":1700000000,\"ts_unix_nano\":1700000000000000000,\"elapsed_s\":1,\"elapsed_clock\":\"monotonic\",\"collection_duration_s\":0.01,\"host\":{},\"cgroup\":{},\"processes\":{},\"observations\":[]}\n"
	serveRemoteTelemetry(t, func(_, path string) string {
		if path == session.SimpleHostTelemetryFile(jobID) {
			return raw
		}
		return ""
	})
	reportCompletion(t, runID)
	store := telemetryarchive.NewMemoryStore()
	store.PutErr = telemetryarchive.ErrSimulatedTransport
	useTelemetryStore(t, store)

	if err := syncJobHostTelemetry(database, job, time.Second); !errors.Is(err, telemetryarchive.ErrPublicationUnverified) {
		t.Fatalf("failed host relay = %v", err)
	}
	if rows, err := db.GetHostTelemetryByRun(database, runID); err != nil || len(rows) != 1 {
		t.Fatalf("host observations after failed relay = %v, %v", rows, err)
	}
	if object, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind); err != nil || object != nil {
		t.Fatalf("receipt after failed relay = %+v, %v", object, err)
	}
	// The next terminal sync retries and completes custody.
	store.PutErr = nil
	if err := syncJobHostTelemetry(database, job, time.Second); err != nil {
		t.Fatalf("retried host relay: %v", err)
	}
	if rows, err := db.GetHostTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("host observations after retried relay = %v, %v", rows, err)
	}
}

func TestSyncJobHostTelemetryImportsWhileAttemptIsRunning(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	raw := hostLine
	serveRemoteTelemetry(t, func(_, path string) string {
		if path == session.SimpleHostTelemetryFile(jobID) {
			return raw
		}
		return ""
	})
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)

	if err := syncJobHostTelemetry(database, job, time.Second); err != nil {
		t.Fatalf("sync running host telemetry: %v", err)
	}
	if store.Puts != 0 {
		t.Fatal("a running attempt's provisional stream was published as final")
	}
	raw += "{\"version\":1,\"ts\":1699999999,\"ts_unix_nano\":1699999999000000000,\"elapsed_s\":2,\"elapsed_clock\":\"monotonic\",\"collection_duration_s\":0.01,\"host\":{},\"cgroup\":{},\"processes\":{},\"observations\":[{\"source\":\"test\",\"scope\":\"host\",\"status\":\"observed\"}]}\n"
	if err := syncJobHostTelemetry(database, job, time.Second); err != nil {
		t.Fatalf("sync after wall-clock rollback: %v", err)
	}
	rows, err := db.GetHostTelemetryByRun(database, runID)
	if err != nil || len(rows) != 2 || rows[0].ElapsedS != 2 || rows[1].ElapsedS != 1 {
		t.Fatalf("wall-clock rollback dropped a monotonic observation: %+v, %v", rows, err)
	}
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	reportCompletion(t, runID)
	if err := syncJobHostTelemetry(database, job, time.Second); err != nil {
		t.Fatalf("archive an append-only stream across wall-clock rollback: %v", err)
	}
	if object, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind); err != nil || object == nil || object.SizeBytes != int64(len(raw)) || !object.Durable() {
		t.Fatalf("rolled-back clock prevented durable raw retention: %+v, %v", object, err)
	}
}

// Terminal logical status is not completion evidence: a canceled or killed
// job may still be writing, and a per-job file may hold another attempt's
// stream. Without the queue runner's record for exactly this attempt, every
// stream stays a provisional relational checkpoint and nothing reaches the
// attempt's immutable keys.
func TestTerminalSSHStreamsWithoutExactAttemptCompletionAreNotArchived(t *testing.T) {
	for _, tc := range []struct {
		name     string
		metadata string
		record   func(runID int64) string
	}{
		{name: "no completion record (canceled but still running)", record: func(int64) string { return "" }},
		{name: "record for another attempt", record: func(runID int64) string { return fmt.Sprintf(`{"run_id":%d,"exit_code":0}`, runID+7) }},
		{name: "record without attempt identity", record: func(int64) string { return `{"exit_code":0}` }},
		{name: "record contradicting the metadata fence", metadata: "completion_token=fresh\n",
			record: func(runID int64) string {
				return fmt.Sprintf(`{"run_id":%d,"exit_code":0,"completion_token":"stale"}`, runID)
			}},
		{name: "unreadable record", record: func(int64) string { return "{truncated" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			isolateSpools(t)
			database := db.SetupTestDB(t)
			jobID, runID, job := sshAttempt(t, database)
			if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			streams := map[string]string{
				session.SimpleTimeseriesFile(jobID):    "{\"ts\":10,\"cpu_pct\":25}\n",
				session.SimpleTelemetryFile(jobID):     "{\"ts\":10,\"elapsed_s\":1,\"proc_rss_kb\":42}\n",
				session.SimpleHostTelemetryFile(jobID): hostLine,
			}
			serveRemoteTelemetry(t, func(_, path string) string { return streams[path] })
			t.Cleanup(setQueueRemoteClientForTesting(mockQueueRemote{metadata: tc.metadata, completionRecord: tc.record(runID)}))
			store := telemetryarchive.NewMemoryStore()
			useTelemetryStore(t, store)

			for kind, sync := range map[string]func(*sql.DB, *db.Job, time.Duration) error{
				db.TimeseriesRawKind:    syncJobTimeseries,
				db.TelemetryRawKind:     syncJobTelemetry,
				db.HostTelemetryRawKind: syncJobHostTelemetry,
			} {
				if err := sync(database, job, time.Second); !errors.Is(err, ErrTelemetrySourceUnconfirmed) {
					t.Fatalf("%s sync = %v, want an unconfirmed source", kind, err)
				}
				if obj, err := db.GetRawTelemetryObject(database, runID, kind); err != nil || obj != nil {
					t.Fatalf("%s receipt from unconfirmed source = %+v, %v", kind, obj, err)
				}
			}
			if store.Puts != 0 {
				t.Fatalf("%d unconfirmed streams were published at immutable keys", store.Puts)
			}
			if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 1 {
				t.Fatalf("provisional timeseries rows = %v, %v", rows, err)
			}
			if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 1 {
				t.Fatalf("provisional rich rows = %v, %v", rows, err)
			}
			if rows, err := db.GetHostTelemetryByRun(database, runID); err != nil || len(rows) != 1 {
				t.Fatalf("provisional host rows = %v, %v", rows, err)
			}
		})
	}
}

// completionSequence returns successive completion records, simulating a
// retry that archives the finished attempt's files between two reads.
type completionSequence struct {
	mockQueueRemote
	records []string
	calls   *int
}

func (s completionSequence) CompletionRecord(string, int64, time.Duration) (string, error) {
	record := s.records[min(*s.calls, len(s.records)-1)]
	*s.calls++
	return record, nil
}

func TestTerminalSSHStreamReplacedDuringReadIsNotArchived(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	// The record names the attempt before the read; by the time the read
	// finishes, the per-job files belong to a new attempt with no record yet.
	calls := 0
	t.Cleanup(setQueueRemoteClientForTesting(completionSequence{
		records: []string{fmt.Sprintf(`{"run_id":%d,"exit_code":0}`, runID), ""},
		calls:   &calls,
	}))
	serveRemoteTelemetry(t, func(_, path string) string {
		if path == session.SimpleTimeseriesFile(jobID) {
			return "{\"ts\":50,\"cpu_pct\":1}\n"
		}
		return ""
	})
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)

	if err := syncJobTimeseries(database, job, time.Second); !errors.Is(err, ErrTelemetrySourceUnconfirmed) {
		t.Fatalf("replaced stream = %v, want unconfirmed", err)
	}
	if calls != 2 {
		t.Fatalf("completion observed %d times, want once before and once after the read", calls)
	}
	if store.Puts != 0 {
		t.Fatal("a stream read across an attempt replacement was published")
	}
	if obj, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil || obj != nil {
		t.Fatalf("receipt for a replaced stream = %+v, %v", obj, err)
	}
}

func TestOversizedSSHStreamIsRefusedAndSpoolRemoved(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	isolateSpools(t)
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	if err := db.InsertTimeseries(database, jobID, []db.TimeseriesSample{{Ts: 10, CPUPct: 25}}); err != nil {
		t.Fatal(err)
	}
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	previous := maxTelemetrySpoolBytes
	maxTelemetrySpoolBytes = 32
	t.Cleanup(func() { maxTelemetrySpoolBytes = previous })
	serveRemoteTelemetry(t, func(_, path string) string {
		if path == session.SimpleTimeseriesFile(jobID) {
			return strings.Repeat("{\"ts\":10,\"cpu_pct\":25}\n", 8)
		}
		return ""
	})
	reportCompletion(t, runID)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)

	if err := syncJobTimeseries(database, job, time.Second); err == nil || !strings.Contains(err.Error(), "bound") {
		t.Fatalf("oversized stream = %v, want a visible bounded-read failure", err)
	}
	if store.Puts != 0 {
		t.Fatal("an oversized stream was published")
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 1 {
		t.Fatalf("rows after refused read = %v, %v", rows, err)
	}
}

// An SSH read failure is reported, not mistaken for an absent stream.
func TestSSHStreamReadFailureIsVisible(t *testing.T) {
	database := db.SetupTestDB(t)
	_, _, job := sshAttempt(t, database)
	previous := streamTelemetrySSH
	streamTelemetrySSH = func(context.Context, string, string, io.Writer) error {
		return errors.New("connection reset")
	}
	t.Cleanup(func() { streamTelemetrySSH = previous })
	if err := syncJobTimeseries(database, job, time.Second); err == nil || !strings.Contains(err.Error(), "connection reset") {
		t.Fatalf("failed read = %v", err)
	}
}

// A remote read that fails because the file cannot be read or resolved is
// unknown, not confirmed absence: it is reported, nothing is recorded for
// that stream, and the attempt's other streams still archive.
func TestFailedRemoteReadIsUnknownAndDoesNotStarveOtherStreams(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	isolateSpools(t)
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	rich := "{\"ts\":10,\"elapsed_s\":1,\"proc_rss_kb\":42}\n"
	serveRemoteTelemetryWithError(t, func(_, path string) (string, error) {
		if path == session.SimpleTelemetryFile(jobID) {
			return rich, nil
		}
		return "", errors.New("permission denied") // timeseries and host streams fail to read
	})
	reportCompletion(t, runID)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)

	for kind, sync := range map[string]func(*sql.DB, *db.Job, time.Duration) error{
		db.TimeseriesRawKind:    syncJobTimeseries,
		db.HostTelemetryRawKind: syncJobHostTelemetry,
	} {
		if err := sync(database, job, time.Second); err == nil || !strings.Contains(err.Error(), "stream state unknown") {
			t.Fatalf("%s read failure = %v, want a reported unknown read", kind, err)
		}
		if obj, err := db.GetRawTelemetryObject(database, runID, kind); err != nil || obj != nil {
			t.Fatalf("%s receipt after an unknown read = %+v, %v", kind, obj, err)
		}
	}
	if summary, err := db.GetTimeseriesSummaryByRun(database, runID); err != nil || summary != nil {
		t.Fatalf("an unknown read produced a timeseries summary: %+v, %v", summary, err)
	}
	if err := syncJobTelemetry(database, job, time.Second); err != nil {
		t.Fatalf("healthy rich stream beside failed reads: %v", err)
	}
	if remote, ok := store.Object(r2keys.JobAttemptRawTelemetry(jobID, runID)); !ok || string(remote) != rich {
		t.Fatalf("rich R2 object = %q, %v", remote, ok)
	}
}

// A confirmed-complete stream with a malformed or truncated record is
// refused whole: nothing is imported or published, the producer file stays
// on the host for a later pass, and the spool is removed.
func TestMalformedCompleteSSHStreamIsRefusedAndSpoolRemoved(t *testing.T) {
	good := "{\"ts\":10,\"cpu_pct\":25}\n"
	for name, producer := range map[string]string{
		"malformed record":       good + "{\"ts\":11,\"cpu_pct\":\n" + good,
		"truncated final record": good + "{\"ts\":12,\"cpu_",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			isolateSpools(t)
			database := db.SetupTestDB(t)
			jobID, runID, job := sshAttempt(t, database)
			if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			serveRemoteTelemetry(t, func(_, path string) string {
				if path == session.SimpleTimeseriesFile(jobID) {
					return producer
				}
				return ""
			})
			reportCompletion(t, runID)
			store := telemetryarchive.NewMemoryStore()
			useTelemetryStore(t, store)

			if err := syncJobTimeseries(database, job, time.Second); !errors.Is(err, db.ErrMalformedTelemetryJSONL) {
				t.Fatalf("malformed complete stream = %v, want a malformed-stream refusal", err)
			}
			if store.Puts != 0 {
				t.Fatal("a malformed stream was published")
			}
			if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
				t.Fatalf("rows imported from a refused stream = %v, %v", rows, err)
			}
		})
	}
}

// A running attempt's file is a growing checkpoint: an unterminated final
// record is an append in progress, so only whole records are imported and
// the rest arrives on the next read.
func TestRunningSSHCheckpointImportsWholeRecordsOnly(t *testing.T) {
	isolateSpools(t)
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	producer := "{\"ts\":10,\"cpu_pct\":25}\n{\"ts\":11,\"cpu"
	serveRemoteTelemetry(t, func(_, path string) string {
		if path == session.SimpleTimeseriesFile(jobID) {
			return producer
		}
		return ""
	})
	if err := syncJobTimeseries(database, job, time.Second); err != nil {
		t.Fatalf("checkpoint with an append in progress: %v", err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 1 || rows[0].Ts != 10 {
		t.Fatalf("checkpoint rows = %+v, %v", rows, err)
	}
	producer = "{\"ts\":10,\"cpu_pct\":25}\n{\"ts\":11,\"cpu_pct\":30}\n"
	if err := syncJobTimeseries(database, job, time.Second); err != nil {
		t.Fatalf("next checkpoint: %v", err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 2 || rows[1].CPUPct != 30 {
		t.Fatalf("rows after the append completed = %+v, %v", rows, err)
	}
	// A malformed whole record in a checkpoint is never skipped.
	producer += "not a record\n{\"ts\":12,\"cpu_pct\":35}\n"
	if err := syncJobTimeseries(database, job, time.Second); !errors.Is(err, db.ErrMalformedTelemetryJSONL) {
		t.Fatalf("checkpoint with a malformed record = %v", err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("rows after a malformed checkpoint = %+v, %v", rows, err)
	}
}

func TestAbsentSealedTelemetrySettlesAndIsSkipped(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	var probes int
	serveRemoteTelemetry(t, func(string, string) string { probes++; return "" })
	reportCompletion(t, runID)
	if err := syncJobTimeseries(database, job, time.Second); err != nil {
		t.Fatalf("sealed absent stream: %v", err)
	}
	state, err := db.GetTelemetryStreamState(database, runID, db.TimeseriesRawKind)
	if err != nil || state == nil || state.SettledAbsentAt == 0 || state.SettleReason == "" || !strings.Contains(state.SettleReason, "absent on host at ") {
		t.Fatalf("settled absent state = %+v, %v", state, err)
	}
	firstProbes := probes
	if err := syncJobTimeseries(database, job, time.Second); err != nil {
		t.Fatalf("repeat settled sync: %v", err)
	}
	if probes != firstProbes {
		t.Fatalf("settled absent stream was probed again: %d -> %d", firstProbes, probes)
	}
}

func TestUnsealedTelemetryAbsenceIsPersistentlyDeferred(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, runID, job := sshAttempt(t, database)
	if err := RecordJobCompletion(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	serveRemoteTelemetry(t, func(string, string) string { return "" })
	t.Cleanup(setQueueRemoteClientForTesting(mockQueueRemote{})) // legacy runner has no completion seal
	err := syncJobTimeseries(database, job, time.Second)
	if err == nil || !errors.Is(err, errTelemetryReadUnknown) {
		t.Fatalf("unsealed absence = %v, want unknown", err)
	}
	state, err := db.GetTelemetryStreamState(database, runID, db.TimeseriesRawKind)
	if err != nil || state == nil || state.SettledAbsentAt != 0 || state.RetryCount != 1 || state.RetryAfter <= time.Now().Unix() {
		t.Fatalf("unsealed absence retry state = %+v, %v", state, err)
	}
}
