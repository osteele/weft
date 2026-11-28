package ops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ssh"
)

// ErrTelemetrySourceUnconfirmed means a raw stream is not proven to be the
// complete stream of the exact attempt it would be archived for. Its bytes may
// be imported as provisional relational rows, but nothing is published at the
// attempt's immutable key and no rows are pruned.
var ErrTelemetrySourceUnconfirmed = errors.New("raw telemetry source is not confirmed complete for this attempt")

var (
	errTelemetryReadUnknown    = errors.New("stream state unknown")
	errTelemetryStreamAbsent   = errors.New("telemetry stream absent on host")
	errTelemetryStreamDeferred = errors.New("telemetry stream retry deferred")
)

// maxTelemetrySpoolBytes bounds one SSH raw-stream read. A larger stream is
// refused (sources retained) rather than read without limit.
var maxTelemetrySpoolBytes int64 = 1 << 30

var errTelemetrySpoolFull = errors.New("telemetry spool bound exceeded")

// streamTelemetrySSH runs command on host, streaming stdout to w; the process
// is killed when ctx ends. It is the SSH boundary for raw-stream reads.
var streamTelemetrySSH = ssh.StreamWithContext

// telemetrySpool is the owned, seekable temporary copy of one remote raw
// stream. It is the only local copy of those bytes and lives only for one
// sync: the same handle is decoded, re-verified and uploaded, and Close
// releases it and removes the file on every outcome.
type telemetrySpool struct {
	file *os.File
}

func (s *telemetrySpool) Read(p []byte) (int, error) { return s.file.Read(p) }

func (s *telemetrySpool) Seek(offset int64, whence int) (int64, error) {
	return s.file.Seek(offset, whence)
}

// Close releases the handle and removes the spool. It is safe on a nil
// spool and when called more than once.
func (s *telemetrySpool) Close() error {
	if s == nil || s.file == nil {
		return nil
	}
	closeErr := s.file.Close()
	removeErr := os.Remove(s.file.Name())
	s.file = nil
	if errors.Is(closeErr, os.ErrClosed) {
		closeErr = nil
	}
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	return errors.Join(closeErr, removeErr)
}

// remoteCatCommand probes the exact path before reading it. Exit status 3
// means confirmed absence; other failures remain unknown. remoteShellPath
// expands a leading ~/ while quoting the rest of the path.
func remoteCatCommand(path string) string {
	remotePath := remoteShellPath(path)
	return "[ -e " + remotePath + " ] || exit 3; cat -- " + remotePath
}

func remoteShellPath(path string) string {
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }
	switch {
	case path == "~":
		return `"$HOME"`
	case strings.HasPrefix(path, "~/"):
		return `"$HOME"/` + quote(path[2:])
	default:
		return quote(path)
	}
}

// readSSHTelemetry streams one remote raw stream into an owned temporary
// spool, bounded in size by maxTelemetrySpoolBytes and in time by timeout,
// and returns the spool rewound for reading. The caller owns the spool and
// must Close it. Oversize, timeout and transport/read failures are errors; an
// explicit exit-3 existence probe distinguishes absence from unknown. On any
// error no spool remains.
func readSSHTelemetry(host, path string, timeout time.Duration) (_ *telemetrySpool, err error) {
	file, err := os.CreateTemp("", "weft-telemetry-*.jsonl")
	if err != nil {
		return nil, fmt.Errorf("create telemetry spool: %w", err)
	}
	spool := &telemetrySpool{file: file}
	defer func() {
		if err != nil {
			_ = spool.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	sink := &boundedWriter{w: file, remaining: maxTelemetrySpoolBytes, overflow: cancel}
	streamErr := streamTelemetrySSH(ctx, host, remoteCatCommand(path), sink)
	if sink.exceeded {
		return nil, fmt.Errorf("read %s on %s: stream exceeds the %d-byte bound; nothing was imported or published", path, host, maxTelemetrySpoolBytes)
	}
	if streamErr != nil {
		if strings.Contains(streamErr.Error(), "exit status 3") {
			return nil, fmt.Errorf("read %s on %s: %w", path, host, errTelemetryStreamAbsent)
		}
		return nil, fmt.Errorf("read %s on %s (%w): %w", path, host, errTelemetryReadUnknown, streamErr)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("read %s on %s (%w): %w", path, host, errTelemetryReadUnknown, err)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("rewind telemetry spool: %w", err)
	}
	return spool, nil
}

// readSSHStream reads one attempt's stream from its per-job producer file
// into an owned spool the caller must Close. For a terminal attempt it also
// returns why the bytes are not proven to be the attempt's complete stream
// (nil when they are): the read must fall between two observations of the
// queue runner's completion record for exactly runID, and runID must still
// be the job's latest attempt afterwards. A missing file is settled absent
// only when those same exact-run checks bracket the absence probe. The runner writes that record only after
// joining the attempt's collectors under its telemetry fence, so a record for
// exactly runID seals the streams. For a running attempt the bytes are a
// provisional checkpoint and unconfirmed is nil.
func readSSHStream(database *sql.DB, job *db.Job, runID int64, kind, path string, timeout time.Duration, terminal bool) (spool *telemetrySpool, unconfirmed error, err error) {
	if terminal {
		state, stateErr := db.GetTelemetryStreamState(database, runID, kind)
		if stateErr != nil {
			return nil, nil, stateErr
		}
		if state != nil && state.SettledAbsentAt != 0 {
			return nil, nil, errTelemetryStreamAbsent
		}
		if state != nil && state.RetryAfter > time.Now().Unix() {
			return nil, nil, errTelemetryStreamDeferred
		}
	}
	if !terminal {
		spool, err = readSSHTelemetry(job.Host, path, timeout)
		if errors.Is(err, errTelemetryStreamAbsent) {
			err = fmt.Errorf("%w: %w", errTelemetryReadUnknown, err)
		}
		return spool, nil, err
	}
	unconfirmed = confirmSSHAttemptComplete(job, runID, timeout)
	// A complete stream can be tens of MB; it gets the relay budget rather
	// than the status-probe timeout.
	spool, err = readSSHTelemetry(job.Host, path, max(timeout, telemetryPublishTimeout))
	if errors.Is(err, errTelemetryStreamAbsent) {
		if unconfirmed == nil {
			unconfirmed = confirmSSHAttemptComplete(job, runID, timeout)
		}
		if unconfirmed == nil {
			current, lookupErr := db.GetJobByID(database, job.ID)
			if lookupErr != nil {
				return nil, nil, lookupErr
			}
			if current == nil || current.LatestRunID == nil || *current.LatestRunID != runID {
				unconfirmed = fmt.Errorf("%w: attempt %d is no longer job %d's latest attempt", ErrTelemetrySourceUnconfirmed, runID, job.ID)
			}
		}
		if unconfirmed == nil {
			if settleErr := db.SetTelemetryStreamAbsent(database, runID, kind, time.Now()); settleErr != nil {
				return nil, nil, settleErr
			}
			return nil, nil, errTelemetryStreamAbsent
		}
		return nil, nil, fmt.Errorf("%w: %v (%w)", errTelemetryReadUnknown, unconfirmed, errTelemetryStreamAbsent)
	}
	if err != nil {
		return nil, nil, err
	}
	if unconfirmed == nil {
		unconfirmed = confirmSSHAttemptComplete(job, runID, timeout)
	}
	if err := db.ClearTelemetryStreamRetry(database, runID, kind); err != nil {
		_ = spool.Close()
		return nil, nil, err
	}
	if unconfirmed == nil {
		current, err := db.GetJobByID(database, job.ID)
		if err != nil {
			_ = spool.Close()
			return nil, nil, err
		}
		if current == nil || current.LatestRunID == nil || *current.LatestRunID != runID {
			unconfirmed = fmt.Errorf("%w: attempt %d is no longer job %d's latest attempt", ErrTelemetrySourceUnconfirmed, runID, job.ID)
		}
	}
	return spool, unconfirmed, nil
}

// boundedWriter forwards at most remaining bytes, then fails and calls
// overflow so the producer process is stopped instead of blocking.
type boundedWriter struct {
	w         io.Writer
	remaining int64
	written   int64
	exceeded  bool
	overflow  func()
}

func (b *boundedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > b.remaining {
		b.exceeded = true
		b.overflow()
		return 0, errTelemetrySpoolFull
	}
	n, err := b.w.Write(p)
	b.remaining -= int64(n)
	b.written += int64(n)
	return n, err
}
