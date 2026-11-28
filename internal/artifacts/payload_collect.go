package artifacts

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
)

// Collection grace periods. Neither is a retention policy: grace only
// applies after ownership or association has been ruled out.
const (
	// DefaultPayloadStageGrace covers the instant between creating a lease
	// and locking it. An unlocked lease older than this is abandoned.
	DefaultPayloadStageGrace = 2 * time.Minute
	// DefaultUnownedPayloadGrace is the inactivity an unleased body (written
	// by an earlier client that had no ownership protocol) must show before
	// its missing job association is trusted as abandonment.
	DefaultUnownedPayloadGrace = 24 * time.Hour
)

// Bounds for the automatic pass every accumulating payload operation pays.
// Per region (staging, then the legacy root), a pass enumerates at most
// automaticPayloadMaxEnumerated directory entries and inspects at most
// automaticPayloadMaxInspected units; across both it reads (hashes) at most
// automaticPayloadMaxReadBytes and makes at most
// automaticPayloadMaxRemoteChecks remote identity checks.
const (
	automaticPayloadMaxEnumerated   = 512
	automaticPayloadMaxInspected    = 8
	automaticPayloadMaxReadBytes    = 32 << 20
	automaticPayloadMaxRemoteChecks = 4
	automaticPayloadTimeout         = 20 * time.Second
)

// PayloadOutcome is a collected entry's result.
type PayloadOutcome string

const (
	// PayloadOutcomeEligible: removal is proven safe; a dry run stops here.
	PayloadOutcomeEligible PayloadOutcome = "eligible"
	// PayloadOutcomeRemoved: an applied pass unlinked the entry.
	PayloadOutcomeRemoved PayloadOutcome = "removed"
	// PayloadOutcomeRetained: a named blocker keeps the entry.
	PayloadOutcomeRetained PayloadOutcome = "retained"
	// PayloadOutcomeError: a read, query, remote check, or removal failed;
	// the entry is kept and the failure is reported verbatim.
	PayloadOutcomeError PayloadOutcome = "error"
)

// Entry classes.
const (
	PayloadClassOwnedStage   = "owned_stage"
	PayloadClassUnownedStage = "unowned_stage"
	PayloadClassLegacy       = "legacy_payload"
	PayloadClassCaptureTemp  = "capture_temp"
	PayloadClassUnrecognized = "unrecognized"
)

// PayloadCollectOptions configures CollectPayloadStaging. The zero value
// (plus DB/Remote) is a complete dry run, which is what `weft artifact
// payload prune` and a top-level prune use; Bounded selects the automatic
// pass.
type PayloadCollectOptions struct {
	// Apply removes eligible entries; otherwise nothing is mutated (no
	// locks are created, no cursor is written, nothing is unlinked).
	Apply bool
	// DB proves job association. Without it, bodies that might be an
	// accepted packet's local copy are retained as custody_unknown.
	DB *sql.DB
	// Remote proves R2 identity. Without it, bodies whose removal needs a
	// verified remote copy are retained with an explicit blocker.
	Remote PayloadRemote
	Now    time.Time
	// Bounded makes the pass nonblocking (skips when another collector is
	// running), resumes from a persisted cursor, and enforces the Max*
	// budgets (defaults apply when zero). Unbounded passes see everything.
	Bounded         bool
	MaxEnumerated   int
	MaxInspected    int
	MaxReadBytes    int64
	MaxRemoteChecks int
	StageGrace      time.Duration
	UnownedGrace    time.Duration
}

// AutomaticPayloadSweepOptions returns the bounded, applying options used by
// accumulating operations (payload capture and retrieval staging).
func AutomaticPayloadSweepOptions(database *sql.DB, remote PayloadRemote) PayloadCollectOptions {
	return PayloadCollectOptions{Apply: true, Bounded: true, DB: database, Remote: remote}
}

// SweepPayloadStaging is the small bounded cleanup an accumulating payload
// operation pays: there is no timer, so each accumulation clears earlier
// abandoned staging. It never blocks on another collector.
func SweepPayloadStaging(ctx context.Context, database *sql.DB, remote PayloadRemote) (*PayloadCollectReport, error) {
	return CollectPayloadStaging(ctx, AutomaticPayloadSweepOptions(database, remote))
}

func (o PayloadCollectOptions) withDefaults() PayloadCollectOptions {
	if o.Now.IsZero() {
		o.Now = time.Now()
	}
	if o.StageGrace <= 0 {
		o.StageGrace = DefaultPayloadStageGrace
	}
	if o.UnownedGrace <= 0 {
		o.UnownedGrace = DefaultUnownedPayloadGrace
	}
	if o.Bounded {
		if o.MaxEnumerated <= 0 {
			o.MaxEnumerated = automaticPayloadMaxEnumerated
		}
		if o.MaxInspected <= 0 {
			o.MaxInspected = automaticPayloadMaxInspected
		}
		if o.MaxReadBytes <= 0 {
			o.MaxReadBytes = automaticPayloadMaxReadBytes
		}
		if o.MaxRemoteChecks <= 0 {
			o.MaxRemoteChecks = automaticPayloadMaxRemoteChecks
		}
	}
	return o
}

// PayloadJobRef names one job association that influenced a decision.
type PayloadJobRef struct {
	JobID  int64  `json:"job_id"`
	Name   string `json:"name"`
	Status string `json:"status"`
}

// PayloadEntry is one collected file (with its lease, for owned stages).
// Bytes is the body's logical size; it is not a promise of physical free
// space (clones, hardlinks, and snapshots can keep blocks allocated).
type PayloadEntry struct {
	Path        string          `json:"path"`
	Class       string          `json:"class"`
	StageKind   string          `json:"stage_kind,omitempty"`
	Outcome     PayloadOutcome  `json:"outcome"`
	Reason      string          `json:"reason"`
	Detail      string          `json:"detail,omitempty"`
	Bytes       int64           `json:"logical_bytes"`
	SHA256      string          `json:"sha256,omitempty"`
	Remote      string          `json:"remote,omitempty"`
	Jobs        []PayloadJobRef `json:"jobs,omitempty"`
	NamedAssets []string        `json:"named_assets,omitempty"`
}

// PayloadCollectReport is the structured result of one collection pass.
type PayloadCollectReport struct {
	Root     string `json:"root"`
	Applied  bool   `json:"applied"`
	Bounded  bool   `json:"bounded"`
	Complete bool   `json:"complete"`
	// Busy: another collector held the sweep lock, so this bounded pass
	// did nothing.
	Busy           bool           `json:"busy,omitempty"`
	Enumerated     int            `json:"enumerated"`
	Inspected      int            `json:"inspected"`
	ReadBytes      int64          `json:"read_bytes"`
	RemoteChecks   int            `json:"remote_checks"`
	EligibleBytes  int64          `json:"eligible_logical_bytes"`
	ReclaimedBytes int64          `json:"reclaimed_logical_bytes"`
	RetainedBytes  int64          `json:"retained_logical_bytes"`
	Counts         map[string]int `json:"counts"`
	CursorError    string         `json:"cursor_error,omitempty"`
	Entries        []PayloadEntry `json:"entries"`
}

// ErrorEntries returns entries whose read, query, or removal failed.
func (r *PayloadCollectReport) ErrorEntries() []PayloadEntry {
	if r == nil {
		return nil
	}
	var out []PayloadEntry
	for _, entry := range r.Entries {
		if entry.Outcome == PayloadOutcomeError {
			out = append(out, entry)
		}
	}
	return out
}

type payloadRegion int

const (
	payloadRegionStaging payloadRegion = iota
	payloadRegionRoot
)

type payloadCollector struct {
	ctx             context.Context
	opts            PayloadCollectOptions
	report          *PayloadCollectReport
	pending         map[string]struct{}
	pendingComplete bool
	readBudget      int64 // remaining bytes; negative = unbounded
	remoteBudget    int   // remaining checks; negative = unbounded
}

// CollectPayloadStaging classifies (and with Apply, removes) payload staging
// under the data root. It only ever unlinks regular files inside payloads/
// with positive evidence:
//
//   - an owned capture or download stage whose lease is free (its owner is
//     gone) past the stage grace — submission releases capture stages only
//     after verified R2 publication or before acceptance, so no upload
//     prerequisite applies;
//   - a body whose recorded R2 object is proven identical (remote_verified);
//   - an unreferenced body, with no active owner, inactive past the unowned
//     grace, not matching an active capture, and not an explicit artifact's
//     unverified bytes.
//
// It never touches source directories, outputs, the database, backups, or
// R2, and never accepts or replays jobs. Draft, queued, unplaced, and
// unknown-status jobs keep their local packet unless R2 identity is proven.
func CollectPayloadStaging(ctx context.Context, opts PayloadCollectOptions) (*PayloadCollectReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	opts = opts.withDefaults()
	payloadRoot, stagingDir, err := payloadDirs()
	if err != nil {
		return nil, err
	}
	report := &PayloadCollectReport{Root: payloadRoot, Applied: opts.Apply, Bounded: opts.Bounded, Counts: map[string]int{}, Entries: []PayloadEntry{}}
	info, err := os.Lstat(payloadRoot)
	if errors.Is(err, os.ErrNotExist) {
		report.Complete = true
		return report, nil
	}
	if err != nil {
		return report, err
	}
	if !info.IsDir() {
		return report, fmt.Errorf("payload root %s is not a directory", payloadRoot)
	}
	if opts.Apply {
		unlock, acquired, err := lockPayloadSweep(payloadRoot, opts.Bounded)
		if err != nil {
			return report, err
		}
		if !acquired {
			report.Busy = true
			return report, nil
		}
		defer unlock()
	}
	if opts.Bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, automaticPayloadTimeout)
		defer cancel()
	}
	c := &payloadCollector{
		ctx:             ctx,
		opts:            opts,
		report:          report,
		pending:         map[string]struct{}{},
		pendingComplete: true,
		readBudget:      -1,
		remoteBudget:    -1,
	}
	if opts.Bounded {
		c.readBudget, c.remoteBudget = opts.MaxReadBytes, opts.MaxRemoteChecks
	}
	var cursor payloadSweepCursor
	if opts.Bounded {
		cursor, err = loadPayloadSweepCursor(payloadRoot)
		if err != nil {
			report.CursorError = err.Error()
		}
	}
	stagingComplete, stagingNext := c.sweep(payloadRegionStaging, stagingDir, cursor.Staging)
	c.pendingComplete = c.pendingComplete && stagingComplete
	rootComplete, rootNext := c.sweep(payloadRegionRoot, payloadRoot, cursor.Root)
	report.Complete = stagingComplete && rootComplete
	if opts.Bounded && opts.Apply {
		next := payloadSweepCursor{Version: 2, Staging: stagingNext, Root: rootNext}
		if err := savePayloadSweepCursor(payloadRoot, next); err != nil {
			if report.CursorError != "" {
				report.CursorError += "; "
			}
			report.CursorError += err.Error()
		}
	}
	return report, nil
}

// sweep traverses the full region for an explicit prune, or resumes a native
// fixed-size page for automatic cleanup without rescanning held front entries.
func (c *payloadCollector) sweep(region payloadRegion, dir string, cursor payloadDirectoryCursor) (bool, payloadDirectoryCursor) {
	if c.opts.Bounded {
		return c.sweepBounded(region, dir, cursor)
	}
	units, err := c.listAllUnits(region, dir)
	if err != nil {
		c.directoryError(region, dir, err)
		return false, payloadDirectoryCursor{}
	}
	_, stopped := c.inspectUnits(region, dir, units)
	return !stopped, payloadDirectoryCursor{}
}

func (c *payloadCollector) inspectUnits(region payloadRegion, dir string, units []string) (last string, stopped bool) {
	for _, unit := range units {
		if c.ctx.Err() != nil {
			return last, true
		}
		c.report.Inspected++
		if region == payloadRegionStaging {
			c.inspectStaging(dir, unit)
		} else {
			c.inspectRoot(dir, unit)
		}
		last = unit
	}
	return last, false
}

func (c *payloadCollector) directoryError(region payloadRegion, dir string, err error) {
	rel := payloadsDirName
	if region == payloadRegionStaging {
		rel = filepath.Join(payloadsDirName, payloadStagingDirName)
	}
	c.record(PayloadEntry{Path: rel, Class: PayloadClassUnrecognized, Outcome: PayloadOutcomeError, Reason: "directory_read_failed", Detail: fmt.Sprintf("%s: %v", dir, err)})
}

// payloadUnitName maps a directory entry to the unit it belongs to: a
// stage body and its lease are one unit. Collector bookkeeping files and the
// staging directory itself are not units of the root region.
func payloadUnitName(region payloadRegion, name string) string {
	if region == payloadRegionStaging {
		return strings.TrimSuffix(name, payloadLeaseSuffix)
	}
	switch name {
	case payloadStagingDirName, payloadSweepLockName, payloadSweepCursorName, payloadSweepCursorName + ".tmp":
		return ""
	}
	return name
}

func (c *payloadCollector) listAllUnits(region payloadRegion, dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	c.report.Enumerated += len(entries)
	seen := make(map[string]struct{}, len(entries))
	units := make([]string, 0, len(entries))
	for _, entry := range entries {
		unit := payloadUnitName(region, entry.Name())
		if unit == "" {
			continue
		}
		if _, dup := seen[unit]; dup {
			continue
		}
		seen[unit] = struct{}{}
		units = append(units, unit)
	}
	sort.Strings(units)
	return units, nil
}

type payloadDecision struct {
	eligible bool
	outcome  PayloadOutcome
	reason   string
	detail   string
}

func payloadRetain(reason, detail string) payloadDecision {
	return payloadDecision{outcome: PayloadOutcomeRetained, reason: reason, detail: detail}
}

func payloadFailure(reason, detail string) payloadDecision {
	return payloadDecision{outcome: PayloadOutcomeError, reason: reason, detail: detail}
}

func payloadEligible(reason, detail string) payloadDecision {
	return payloadDecision{eligible: true, reason: reason, detail: detail}
}

func (c *payloadCollector) record(entry PayloadEntry) {
	c.report.Counts[string(entry.Outcome)]++
	if entry.Outcome == PayloadOutcomeError {
		c.pendingComplete = false
	}
	switch entry.Outcome {
	case PayloadOutcomeEligible:
		c.report.EligibleBytes += entry.Bytes
	case PayloadOutcomeRemoved:
		c.report.EligibleBytes += entry.Bytes
		c.report.ReclaimedBytes += entry.Bytes
	default:
		c.report.RetainedBytes += entry.Bytes
	}
	c.report.Entries = append(c.report.Entries, entry)
}

func (c *payloadCollector) finish(entry *PayloadEntry, decision payloadDecision) {
	entry.Outcome, entry.Reason = decision.outcome, decision.reason
	if decision.detail != "" {
		entry.Detail = decision.detail
	}
	c.record(*entry)
}

func (c *payloadCollector) inspectStaging(dir, unit string) {
	bodyPath := filepath.Join(dir, unit)
	leasePath := bodyPath + payloadLeaseSuffix
	entry := PayloadEntry{Path: filepath.Join(payloadsDirName, payloadStagingDirName, unit)}
	leaseInfo, leaseErr := os.Lstat(leasePath)
	switch {
	case leaseErr == nil && leaseInfo.Mode().IsRegular() && strings.HasPrefix(unit, payloadStagePrefix):
		c.inspectOwned(&entry, bodyPath, leasePath)
		return
	case leaseErr == nil && leaseInfo.Mode().IsRegular():
		entry.Class = PayloadClassUnrecognized
		c.finish(&entry, payloadRetain("unrecognized_entry", "not a Weft-owned stage lease"))
		return
	case leaseErr == nil:
		entry.Class = PayloadClassUnrecognized
		c.finish(&entry, payloadRetain("not_regular_file", "the lease path is not a regular file"))
		return
	case !errors.Is(leaseErr, os.ErrNotExist):
		entry.Class = PayloadClassOwnedStage
		c.finish(&entry, payloadFailure("local_read_failed", leaseErr.Error()))
		return
	}
	bodyInfo, err := os.Lstat(bodyPath)
	if errors.Is(err, os.ErrNotExist) {
		return // released by its owner while this pass ran
	}
	if err != nil {
		entry.Class = PayloadClassUnrecognized
		c.finish(&entry, payloadFailure("local_read_failed", err.Error()))
		return
	}
	if !bodyInfo.Mode().IsRegular() {
		entry.Class = PayloadClassUnrecognized
		c.finish(&entry, payloadRetain("not_regular_file", "left untouched"))
		return
	}
	entry.Bytes = bodyInfo.Size()
	if !strings.HasPrefix(unit, payloadStagePrefix) && !strings.HasPrefix(unit, payloadLegacyTmpPrefix) {
		entry.Class = PayloadClassUnrecognized
		c.finish(&entry, payloadRetain("unrecognized_entry", "not created by weft payload staging; left untouched"))
		return
	}
	// An unleased stage: an earlier client's capture (no ownership protocol)
	// or a stage whose lease was lost. Association decides.
	entry.Class = PayloadClassUnownedStage
	candidate := &payloadBody{path: bodyPath, info: bodyInfo, storedPath: entry.Path}
	c.apply(&entry, c.classifyBody(&entry, candidate), bodyPath, bodyInfo, "", nil)
}

func (c *payloadCollector) inspectOwned(entry *PayloadEntry, bodyPath, leasePath string) {
	entry.Class = PayloadClassOwnedStage
	lease, err := os.OpenFile(leasePath, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return // released by its owner while this pass ran
	}
	if err != nil {
		c.finish(entry, payloadFailure("local_read_failed", err.Error()))
		return
	}
	defer lease.Close()
	bodyInfo, bodyErr := os.Lstat(bodyPath)
	if bodyErr == nil && bodyInfo.Mode().IsRegular() {
		entry.Bytes = bodyInfo.Size()
	}
	locked, err := tryLockPayloadLease(lease)
	if err != nil {
		c.finish(entry, payloadFailure("local_read_failed", fmt.Sprintf("lock lease: %v", err)))
		return
	}
	if !locked {
		meta, readErr := readPayloadLease(lease)
		if readErr != nil {
			c.pendingComplete = false
			c.finish(entry, payloadRetain("active_owner", "lease is held; identity unavailable: "+readErr.Error()))
			return
		}
		entry.StageKind = string(meta.Kind)
		if isSHA256Hex(meta.SHA256) {
			entry.SHA256 = meta.SHA256
			c.pending[meta.SHA256] = struct{}{}
		} else {
			c.pendingComplete = false
		}
		c.finish(entry, payloadRetain("active_owner", fmt.Sprintf("lease held by pid %d on %s", meta.PID, meta.Host)))
		return
	}
	defer func() { _ = syscall.Flock(int(lease.Fd()), syscall.LOCK_UN) }()
	meta, err := readPayloadLease(lease)
	if err != nil {
		c.finish(entry, payloadFailure("lease_identity_unknown", err.Error()))
		return
	}
	entry.StageKind = string(meta.Kind)
	if isSHA256Hex(meta.SHA256) {
		entry.SHA256 = meta.SHA256
	}
	leaseInfo, err := lease.Stat()
	if err != nil {
		c.finish(entry, payloadFailure("local_read_failed", err.Error()))
		return
	}
	if current, err := os.Lstat(leasePath); err != nil || !os.SameFile(current, leaseInfo) {
		return // released (and unlinked) by its owner just before we locked it
	}
	age := c.opts.Now.Sub(leaseInfo.ModTime())
	if age < c.opts.StageGrace {
		c.finish(entry, payloadRetain("stage_grace", fmt.Sprintf("lease is free but only %s old; grace is %s", age.Round(time.Second), c.opts.StageGrace)))
		return
	}
	if errors.Is(bodyErr, os.ErrNotExist) {
		c.dispose(entry, payloadEligible("orphan_lease", "lease without a body"), "", nil, leasePath, leaseInfo)
		return
	}
	if bodyErr != nil {
		c.finish(entry, payloadFailure("local_read_failed", bodyErr.Error()))
		return
	}
	if !bodyInfo.Mode().IsRegular() {
		c.finish(entry, payloadRetain("not_regular_file", "left untouched"))
		return
	}
	switch meta.Kind {
	case PayloadStageCapture:
		if meta.Phase == payloadPhasePublished {
			c.dispose(entry, payloadEligible("published_capture_stage", "owner exited after verified R2 publication"), bodyPath, bodyInfo, leasePath, leaseInfo)
		} else {
			c.dispose(entry, payloadEligible("abandoned_capture_stage", "owner exited before acceptance; pre-acceptance staging is disposable"), bodyPath, bodyInfo, leasePath, leaseInfo)
		}
	case PayloadStageDownload:
		c.dispose(entry, payloadEligible("abandoned_download_stage", "retrieval staging whose owner exited"), bodyPath, bodyInfo, leasePath, leaseInfo)
	default:
		c.finish(entry, payloadFailure("lease_identity_unknown", "unsupported stage kind"))
	}
}

func (c *payloadCollector) inspectRoot(dir, unit string) {
	path := filepath.Join(dir, unit)
	entry := PayloadEntry{Path: filepath.Join(payloadsDirName, unit)}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		entry.Class = PayloadClassUnrecognized
		c.finish(&entry, payloadFailure("local_read_failed", err.Error()))
		return
	}
	if info.Mode().IsRegular() {
		entry.Bytes = info.Size()
	}
	switch {
	case isSHA256Hex(unit):
		entry.Class = PayloadClassLegacy
		if !info.Mode().IsRegular() {
			c.finish(&entry, payloadRetain("not_regular_file", "left untouched"))
			return
		}
		entry.SHA256 = unit
		candidate := &payloadBody{path: path, info: info, storedPath: entry.Path, claimedDigest: unit, contentAddressed: true}
		c.apply(&entry, c.classifyBody(&entry, candidate), path, info, "", nil)
	case strings.HasPrefix(unit, payloadLegacyTmpPrefix):
		entry.Class = PayloadClassCaptureTemp
		if !info.Mode().IsRegular() {
			c.finish(&entry, payloadRetain("not_regular_file", "left untouched"))
			return
		}
		// A capture temporary is renamed before any job can record it, so it
		// is never a locator; inactivity proves the writer is gone.
		if age := c.opts.Now.Sub(info.ModTime()); age < c.opts.UnownedGrace {
			c.finish(&entry, payloadRetain("capture_temp_within_grace", fmt.Sprintf("modified %s ago; grace is %s", age.Round(time.Second), c.opts.UnownedGrace)))
			return
		}
		c.dispose(&entry, payloadEligible("interrupted_capture_temp", "never a job locator; inactive past grace"), path, info, "", nil)
	default:
		entry.Class = PayloadClassUnrecognized
		c.finish(&entry, payloadRetain("unrecognized_entry", "not created by weft payload staging; left untouched"))
	}
}

func (c *payloadCollector) apply(entry *PayloadEntry, decision payloadDecision, bodyPath string, bodyInfo os.FileInfo, leasePath string, leaseInfo os.FileInfo) {
	if !decision.eligible {
		c.finish(entry, decision)
		return
	}
	c.dispose(entry, decision, bodyPath, bodyInfo, leasePath, leaseInfo)
}

// dispose reports an eligible entry or, when applying, unlinks it after
// confirming the path still names the file that was classified.
func (c *payloadCollector) dispose(entry *PayloadEntry, decision payloadDecision, bodyPath string, bodyInfo os.FileInfo, leasePath string, leaseInfo os.FileInfo) {
	entry.Reason = decision.reason
	if decision.detail != "" {
		entry.Detail = decision.detail
	}
	if !c.opts.Apply {
		entry.Outcome = PayloadOutcomeEligible
		c.record(*entry)
		return
	}
	if bodyPath != "" && bodyInfo != nil {
		current, err := os.Lstat(bodyPath)
		switch {
		case errors.Is(err, os.ErrNotExist):
			entry.Bytes = 0
			entry.Detail = "already removed by another process"
		case err != nil:
			c.finish(entry, payloadFailure("remove_failed", err.Error()))
			return
		case !samePayloadFile(bodyInfo, current):
			c.finish(entry, payloadRetain("changed_during_collection", "the path now names different bytes"))
			return
		default:
			if err := os.Remove(bodyPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				c.finish(entry, payloadFailure("remove_failed", err.Error()))
				return
			}
		}
	}
	if leasePath != "" {
		if current, err := os.Lstat(leasePath); err == nil && (leaseInfo == nil || os.SameFile(current, leaseInfo)) {
			if err := os.Remove(leasePath); err != nil && !errors.Is(err, os.ErrNotExist) {
				entry.Detail = strings.TrimSpace(entry.Detail + "; lease not removed: " + err.Error())
			}
		}
	}
	entry.Outcome = PayloadOutcomeRemoved
	c.record(*entry)
}

func samePayloadFile(a, b os.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

type payloadBody struct {
	path             string
	info             os.FileInfo
	storedPath       string
	claimedDigest    string
	contentAddressed bool // legacy payloads/<sha256>: an old client may reuse it
	local            *PayloadIdentity
}

func (c *payloadCollector) classifyBody(entry *PayloadEntry, body *payloadBody) payloadDecision {
	if c.opts.DB == nil {
		return payloadRetain("custody_unknown", "no job database was available to prove whether an accepted job needs this body")
	}
	// Outputs are never collected here, even a row that (mis)records a file
	// in the payload namespace.
	if outputs, err := db.CountArtifactsByStoredPath(c.ctx, c.opts.DB, body.storedPath); err != nil {
		return payloadFailure("custody_query_failed", err.Error())
	} else if outputs > 0 {
		return payloadRetain("output_artifact_reference", fmt.Sprintf("%d output artifact row(s) record this file", outputs))
	}
	refs, err := db.ListJobPayloadReferences(c.ctx, c.opts.DB, body.storedPath, body.claimedDigest)
	if err != nil {
		return payloadFailure("custody_query_failed", err.Error())
	}
	var protective []db.JobPayloadReference
	for _, ref := range refs {
		if filepath.Clean(ref.StoredPath) != body.storedPath {
			continue // same digest under another locator: not this body's custody
		}
		status := ref.Status
		if status == "" {
			status = "unknown"
		}
		entry.Jobs = append(entry.Jobs, PayloadJobRef{JobID: ref.JobID, Name: ref.Name, Status: status})
		protective = append(protective, ref)
	}
	if len(entry.Jobs) == 0 {
		return c.classifyUnreferenced(entry, body)
	}
	var targets []payloadRemoteTarget
	seen := map[string]struct{}{}
	for _, ref := range protective {
		key := ref.R2Key + "\x00" + ref.SHA256 + "\x00" + fmt.Sprint(ref.SizeBytes)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		targets = append(targets, payloadRemoteTarget{key: ref.R2Key, want: PayloadIdentity{Size: ref.SizeBytes, SHA256: ref.SHA256}})
	}
	return c.verifyRemote(entry, body, targets, "accepted_packet", fmt.Sprintf("%d job(s) recorded this body; a terminal status does not prove its uploaded replica exists", len(protective)))
}

func (c *payloadCollector) classifyUnreferenced(entry *PayloadEntry, body *payloadBody) payloadDecision {
	if age := c.opts.Now.Sub(body.info.ModTime()); age < c.opts.UnownedGrace {
		return payloadRetain("unreferenced_within_grace", fmt.Sprintf("no ownership lease and modified %s ago; unowned bytes need %s of inactivity", age.Round(time.Second), c.opts.UnownedGrace))
	}
	digest := body.claimedDigest
	if digest == "" {
		local, decision, ok := c.hashLocal(body)
		if !ok {
			return decision
		}
		digest = local.SHA256
		entry.SHA256 = digest
	}
	if body.contentAddressed {
		if _, pending := c.pending[digest]; pending {
			return payloadRetain("pending_capture_identity", "an active capture holds the same content")
		}
		if !c.pendingComplete {
			return payloadRetain("pending_identities_incomplete", "not every active capture was observed in this pass")
		}
	}
	names, err := db.ListNamedAssetNamesByContentHash(c.ctx, c.opts.DB, digest)
	if err != nil {
		return payloadFailure("custody_query_failed", err.Error())
	}
	entry.NamedAssets = names
	if len(names) == 0 {
		return payloadEligible("unreferenced_inactive", "no job, explicit artifact, or active capture references it")
	}
	size := body.info.Size()
	return c.verifyRemote(entry, body, []payloadRemoteTarget{{key: dataplane.NamedAsset(digest), want: PayloadIdentity{Size: size, SHA256: digest}}}, "explicit_artifact", "an explicitly published named asset has these bytes")
}

type payloadRemoteTarget struct {
	key  string
	want PayloadIdentity
}

// verifyRemote makes removal of a still-needed body depend on proven R2
// identity of every recorded target.
func (c *payloadCollector) verifyRemote(entry *PayloadEntry, body *payloadBody, targets []payloadRemoteTarget, subject, need string) payloadDecision {
	if c.opts.Remote == nil {
		entry.Remote = "not_configured"
		return payloadRetain(subject+"_remote_unverified", need+"; R2 is not configured, so this local body may be the only copy")
	}
	local, decision, ok := c.hashLocal(body)
	if !ok {
		return decision
	}
	entry.SHA256 = local.SHA256
	localMatches := true
	for _, target := range targets {
		if c.remoteBudget == 0 {
			entry.Remote = "deferred"
			return payloadRetain("deferred_remote_budget", "this pass's remote-check budget is spent; `weft artifact payload prune` covers it")
		}
		if c.remoteBudget > 0 {
			c.remoteBudget--
		}
		c.report.RemoteChecks++
		want := target.want
		if local.Size == want.Size && local.SHA256 == want.SHA256 {
			want.MD5 = local.MD5
		} else {
			localMatches = false
		}
		state, n, err := VerifyRemotePayload(c.ctx, c.opts.Remote, target.key, want, c.readAllowance())
		c.consumeRead(n)
		switch state {
		case RemotePayloadVerified:
			continue
		case RemotePayloadAbsent:
			entry.Remote = "absent"
			return payloadRetain(subject+"_sole_copy", fmt.Sprintf("%s; R2 object %s is absent", need, target.key))
		case RemotePayloadMismatch:
			entry.Remote = "mismatch"
			return payloadRetain(subject+"_remote_mismatch", fmt.Sprintf("%s; R2 object %s does not hold the recorded bytes", need, target.key))
		default:
			if errors.Is(err, ErrPayloadReadBudget) {
				entry.Remote = "deferred"
				return payloadRetain("deferred_read_budget", "verifying the remote copy exceeds this pass's read budget; `weft artifact payload prune` covers it")
			}
			entry.Remote = "unknown"
			return payloadFailure("remote_check_failed", fmt.Sprintf("%s: %v", target.key, err))
		}
	}
	entry.Remote = "verified"
	detail := "R2 holds verified identical bytes"
	if !localMatches {
		detail = "R2 holds the verified recorded bytes; this local body does not match them"
	}
	return payloadEligible("remote_verified", detail)
}

func (c *payloadCollector) readAllowance() int64 {
	if c.readBudget < 0 {
		return 0 // unbounded
	}
	return max(c.readBudget, 1)
}

func (c *payloadCollector) consumeRead(n int64) {
	c.report.ReadBytes += n
	if c.readBudget >= 0 {
		c.readBudget = max(c.readBudget-n, 0)
	}
}

func (c *payloadCollector) hashLocal(body *payloadBody) (PayloadIdentity, payloadDecision, bool) {
	if body.local != nil {
		return *body.local, payloadDecision{}, true
	}
	size := body.info.Size()
	if c.readBudget >= 0 && size > c.readBudget {
		return PayloadIdentity{}, payloadRetain("deferred_read_budget", fmt.Sprintf("hashing %d bytes exceeds this pass's remaining read budget; `weft artifact payload prune` covers it", size)), false
	}
	file, err := os.Open(body.path)
	if err != nil {
		return PayloadIdentity{}, payloadFailure("local_read_failed", err.Error()), false
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return PayloadIdentity{}, payloadFailure("local_read_failed", err.Error()), false
	}
	if !samePayloadFile(body.info, opened) {
		return PayloadIdentity{}, payloadRetain("changed_during_collection", "the path now names different bytes"), false
	}
	shaHash, md5Hash := sha256.New(), md5.New()
	n, err := io.Copy(io.MultiWriter(shaHash, md5Hash), io.LimitReader(file, size+1))
	c.consumeRead(n)
	if err != nil {
		return PayloadIdentity{}, payloadFailure("local_read_failed", err.Error()), false
	}
	if n != size {
		return PayloadIdentity{}, payloadRetain("changed_during_collection", "size changed while hashing"), false
	}
	body.local = &PayloadIdentity{Size: n, SHA256: hex.EncodeToString(shaHash.Sum(nil)), MD5: hex.EncodeToString(md5Hash.Sum(nil))}
	return *body.local, payloadDecision{}, true
}

func tryLockPayloadLease(file *os.File) (bool, error) {
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func readPayloadLease(file *os.File) (payloadStageLease, error) {
	var buffer [payloadLeaseMaxBytes + 1]byte
	n, err := file.ReadAt(buffer[:], 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return payloadStageLease{}, err
	}
	if n > payloadLeaseMaxBytes {
		return payloadStageLease{}, fmt.Errorf("stage lease exceeds %d bytes", payloadLeaseMaxBytes)
	}
	var meta payloadStageLease
	if err := json.Unmarshal(buffer[:n], &meta); err != nil {
		return meta, err
	}
	if meta.Version != 1 || meta.PID <= 0 || meta.CreatedUnix <= 0 {
		return meta, fmt.Errorf("unknown stage lease identity")
	}
	if meta.Kind != PayloadStageCapture && meta.Kind != PayloadStageDownload {
		return meta, fmt.Errorf("unsupported stage lease kind")
	}
	if meta.Phase != payloadPhaseCreated && meta.Phase != payloadPhaseCaptured && meta.Phase != payloadPhasePublished {
		return meta, fmt.Errorf("unsupported stage lease phase")
	}
	return meta, nil
}

func lockPayloadSweep(payloadRoot string, nonblocking bool) (func(), bool, error) {
	file, err := os.OpenFile(filepath.Join(payloadRoot, payloadSweepLockName), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, false, fmt.Errorf("open payload sweep lock: %w", err)
	}
	mode := syscall.LOCK_EX
	if nonblocking {
		mode |= syscall.LOCK_NB
	}
	if err := syscall.Flock(int(file.Fd()), mode); err != nil {
		_ = file.Close()
		if nonblocking && errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("lock payload sweep: %w", err)
	}
	return func() {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		_ = file.Close()
	}, true, nil
}

// payloadSweepCursor stores only bounded advisory directory pages.
type payloadSweepCursor struct {
	Version int                    `json:"version"`
	Staging payloadDirectoryCursor `json:"staging"`
	Root    payloadDirectoryCursor `json:"root"`
}

func loadPayloadSweepCursor(payloadRoot string) (payloadSweepCursor, error) {
	file, err := os.OpenFile(filepath.Join(payloadRoot, payloadSweepCursorName), os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return payloadSweepCursor{}, nil
	}
	if err != nil {
		return payloadSweepCursor{}, err
	}
	defer file.Close()
	const maximum = 64 << 10
	data, err := io.ReadAll(io.LimitReader(file, maximum+1))
	if err != nil {
		return payloadSweepCursor{}, err
	}
	if len(data) > maximum {
		return payloadSweepCursor{}, fmt.Errorf("payload sweep cursor exceeds %d bytes", maximum)
	}
	var cursor payloadSweepCursor
	if err := json.Unmarshal(data, &cursor); err != nil {
		return payloadSweepCursor{}, err
	}
	if cursor.Version != 2 || !cursor.Staging.valid() || !cursor.Root.valid() {
		return payloadSweepCursor{}, fmt.Errorf("payload sweep cursor has an unsupported version or invalid page")
	}
	return cursor, nil
}

func savePayloadSweepCursor(payloadRoot string, cursor payloadSweepCursor) error {
	file, err := os.CreateTemp(payloadRoot, ".sweep-cursor-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err := json.NewEncoder(file).Encode(cursor); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), filepath.Join(payloadRoot, payloadSweepCursorName))
}
