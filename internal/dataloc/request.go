package dataloc

import (
	"database/sql"
	"fmt"
	"regexp"
	"time"
)

type RequestStatus string

const (
	RequestPending   RequestStatus = "pending"
	RequestRunning   RequestStatus = "running"
	RequestCompleted RequestStatus = "completed"
	RequestFailed    RequestStatus = "failed"
)

type DataRequest struct {
	ID          int64
	Host        string
	Asset       DataAsset
	Revision    string
	Status      RequestStatus
	Error       string
	RemotePath  string
	SizeBytes   int64
	RequestedAt time.Time
	StartedAt   *time.Time
	CompletedAt *time.Time

	// RemoteHost and RemoteRunID are the exact detached remote execution this
	// request owns; BoundAt is when the identity was bound at the running
	// transition, always at or before the actual spawn. Empty for rows
	// created before run custody was persisted.
	RemoteHost  string
	RemoteRunID string
	BoundAt     *time.Time
}

// remoteRunIDPattern matches the run identity NewRemoteRunID allocates:
// <unix-seconds>-<16 hex>. Anything else cannot be a run directory weft's
// detached runner created, so it must never be observed or settled against.
var remoteRunIDPattern = regexp.MustCompile(`^[0-9]+-[0-9a-f]{16}$`)

// validateRemoteRunID reports whether runID names a weft data-fetch run.
func validateRemoteRunID(runID string) error {
	if !remoteRunIDPattern.MatchString(runID) {
		return fmt.Errorf("run id %q is not a weft data-fetch run identity (expected <unix-seconds>-<16 hex>)", runID)
	}
	return nil
}

// RemoteExecution is the exact identity of one detached remote run: the host
// it was spawned on and the run directory name under ~/.cache/weft/data-fetch/.
// It is allocated before the spawn and persisted with the request's running
// transition, so a later observer can find the request's own run even when
// the original CLI observer died.
type RemoteExecution struct {
	Host  string
	RunID string
}

// Validate rejects identities that could not name a real run directory.
func (e RemoteExecution) Validate() error {
	if e.Host == "" {
		return fmt.Errorf("remote execution host is required")
	}
	if err := validateRemoteRunID(e.RunID); err != nil {
		return err
	}
	return nil
}

// NewRemoteExecution allocates a fresh run identity for host: the exact
// (host, run) pair a request binds to at its running transition, before any
// process is spawned on the host.
func NewRemoteExecution(host string) (RemoteExecution, error) {
	runID, err := NewRemoteRunID()
	if err != nil {
		return RemoteExecution{}, err
	}
	exec := RemoteExecution{Host: host, RunID: runID}
	if err := exec.Validate(); err != nil {
		return RemoteExecution{}, err
	}
	return exec, nil
}

// BindingState classifies the persisted run custody of a request.
type BindingState int

const (
	BindingUnbound   BindingState = iota // no recorded execution (pre-custody rows)
	BindingMalformed                     // recorded but not a valid run identity
	BindingValid
)

// Binding classifies the request's recorded remote execution without
// guessing. A row created before custody was persisted is BindingUnbound; a
// row whose recorded identity cannot name a real run directory is
// BindingMalformed. Neither may be repaired from timestamps or directory
// shapes: reconciliation refuses to settle both.
func (r *DataRequest) Binding() (RemoteExecution, BindingState) {
	if r == nil || r.RemoteHost == "" || r.RemoteRunID == "" {
		return RemoteExecution{}, BindingUnbound
	}
	exec := RemoteExecution{Host: r.RemoteHost, RunID: r.RemoteRunID}
	if err := exec.Validate(); err != nil {
		return RemoteExecution{}, BindingMalformed
	}
	return exec, BindingValid
}

type CreateRequestParams struct {
	Host     string
	Asset    DataAsset
	Revision string
}

func CreateDataRequest(db *sql.DB, params CreateRequestParams) (*DataRequest, error) {
	if params.Host == "" {
		return nil, fmt.Errorf("host is required")
	}
	if params.Asset.Kind == "" || params.Asset.ID == "" {
		return nil, fmt.Errorf("asset is required")
	}
	if params.Revision == "" {
		params.Revision = "main"
	}

	requestedAt := time.Now().UTC().Truncate(time.Second)
	result, err := db.Exec(`
		INSERT INTO data_requests (
			host, asset_kind, asset_id, revision, status, requested_at
		) VALUES (?, ?, ?, ?, ?, ?)
	`, params.Host, string(params.Asset.Kind), params.Asset.ID, params.Revision, string(RequestPending), requestedAt.Unix())
	if err != nil {
		return nil, err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return nil, err
	}
	return GetDataRequest(db, id)
}

func GetDataRequest(db *sql.DB, id int64) (*DataRequest, error) {
	row := db.QueryRow(`
		SELECT id, host, asset_kind, asset_id, revision, status, error_message,
			remote_path, size_bytes, requested_at, started_at, completed_at,
			remote_host, remote_run_id, bound_at
		FROM data_requests
		WHERE id = ?
	`, id)
	request, err := scanDataRequest(rowScanner{row: row})
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return request, nil
}

func ListDataRequests(db *sql.DB, host string) ([]DataRequest, error) {
	query := `
		SELECT id, host, asset_kind, asset_id, revision, status, error_message,
			remote_path, size_bytes, requested_at, started_at, completed_at,
			remote_host, remote_run_id, bound_at
		FROM data_requests
	`
	args := []any{}
	if host != "" {
		query += ` WHERE host = ?`
		args = append(args, host)
	}
	query += ` ORDER BY requested_at DESC, id DESC`
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var requests []DataRequest
	for rows.Next() {
		req, err := scanDataRequest(rowScanner{rows: rows})
		if err != nil {
			return nil, err
		}
		requests = append(requests, *req)
	}
	return requests, rows.Err()
}

// MarkDataRequestRunning records the request's running transition together
// with the exact remote execution it is about to spawn. execution must be
// persisted here — before runDetachedRemoteCommand allocates anything on the
// host — so an observer that dies mid-download leaves a replacement observer
// a durable request↔run binding instead of an orphaned guess. Only a pending
// request on the selected host can bind once; running and settled bindings
// are immutable, so an old observer cannot settle a replacement execution.
func MarkDataRequestRunning(db *sql.DB, id int64, execution RemoteExecution) error {
	if err := execution.Validate(); err != nil {
		return fmt.Errorf("bind remote execution to request %d: %w", id, err)
	}
	startedAt := time.Now().UTC().Truncate(time.Second)
	result, err := db.Exec(`
		UPDATE data_requests
		SET status = ?, started_at = ?, error_message = '', completed_at = NULL,
			remote_host = ?, remote_run_id = ?, bound_at = ?
		WHERE id = ? AND status = ? AND host = ?
	`, string(RequestRunning), startedAt.Unix(), execution.Host, execution.RunID, startedAt.Unix(), id, string(RequestPending), execution.Host)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return fmt.Errorf("data request %d cannot bind a run unless pending on %s", id, execution.Host)
	}
	return nil
}

// SettleDataRequestCompleted is the guarded terminal settlement: it completes
// a request only while it is still recorded running. A request that another
// observer already settled — or that changed state concurrently — is left
// untouched, and the caller learns it lost the compare-and-swap. Repeating a
// settlement therefore never overwrites an earlier outcome.
func SettleDataRequestCompleted(db *sql.DB, id int64, entry HostDataEntry) (bool, error) {
	completedAt := time.Now().UTC().Truncate(time.Second)
	result, err := db.Exec(`
		UPDATE data_requests
		SET status = ?, error_message = '', remote_path = ?, size_bytes = ?, completed_at = ?
		WHERE id = ? AND status = ?
	`, string(RequestCompleted), entry.Path, entry.SizeBytes, completedAt.Unix(), id, string(RequestRunning))
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

// SettlePendingDataRequestFailed settles a request that failed before a
// remote run was bound or spawned. It applies only to the pending state, so
// it cannot erase run custody if the running transition actually succeeded.
func SettlePendingDataRequestFailed(db *sql.DB, id int64, errMessage string) (bool, error) {
	if errMessage == "" {
		return false, fmt.Errorf("refusing to fail request %d without a recorded reason", id)
	}
	completedAt := time.Now().UTC().Truncate(time.Second)
	result, err := db.Exec(`
		UPDATE data_requests
		SET status = ?, error_message = ?, completed_at = ?
		WHERE id = ? AND status = ?
	`, string(RequestFailed), errMessage, completedAt.Unix(), id, string(RequestPending))
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

// SettleDataRequestFailed is the guarded terminal failure: like
// SettleDataRequestCompleted it applies only while the request is still
// running, and a settled or concurrently changed request is never
// overwritten. errMessage must say why — a failure without a reason is not
// honest custody.
func SettleDataRequestFailed(db *sql.DB, id int64, errMessage string) (bool, error) {
	if errMessage == "" {
		return false, fmt.Errorf("refusing to fail request %d without a recorded reason", id)
	}
	completedAt := time.Now().UTC().Truncate(time.Second)
	result, err := db.Exec(`
		UPDATE data_requests
		SET status = ?, error_message = ?, completed_at = ?
		WHERE id = ? AND status = ?
	`, string(RequestFailed), errMessage, completedAt.Unix(), id, string(RequestRunning))
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

type scanner interface {
	Scan(dest ...any) error
}

type rowScanner struct {
	row  *sql.Row
	rows *sql.Rows
}

func (s rowScanner) Scan(dest ...any) error {
	if s.row != nil {
		return s.row.Scan(dest...)
	}
	return s.rows.Scan(dest...)
}

func scanDataRequest(s scanner) (*DataRequest, error) {
	var req DataRequest
	var kind string
	var status string
	var requestedAt int64
	var startedAt sql.NullInt64
	var completedAt sql.NullInt64
	var boundAt sql.NullInt64
	if err := s.Scan(
		&req.ID,
		&req.Host,
		&kind,
		&req.Asset.ID,
		&req.Revision,
		&status,
		&req.Error,
		&req.RemotePath,
		&req.SizeBytes,
		&requestedAt,
		&startedAt,
		&completedAt,
		&req.RemoteHost,
		&req.RemoteRunID,
		&boundAt,
	); err != nil {
		return nil, err
	}
	req.Asset.Kind = AssetKind(kind)
	req.Status = RequestStatus(status)
	req.RequestedAt = time.Unix(requestedAt, 0).UTC()
	if startedAt.Valid {
		t := time.Unix(startedAt.Int64, 0).UTC()
		req.StartedAt = &t
	}
	if completedAt.Valid {
		t := time.Unix(completedAt.Int64, 0).UTC()
		req.CompletedAt = &t
	}
	if boundAt.Valid {
		t := time.Unix(boundAt.Int64, 0).UTC()
		req.BoundAt = &t
	}
	return &req, nil
}
