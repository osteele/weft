package artifacts

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Client cache capture staging layout, relative to ArtifactCacheDir. It mirrors
// the payload staging conventions (see payloads.go) inside the disposable
// client cache root:
//
//	staging/c-<id>/body       one capture's transient body (file or directory)
//	staging/c-<id>/           also owns its writers' partial and temporary files
//	staging/c-<id>.lease      that capture's ownership lease
//
// The lease is created first and held under an exclusive flock for the
// capture's whole life; the kernel drops it when the owner dies, so a later
// nonblocking probe proves the owner is gone without consulting file names,
// ages, or the rest of the cache. The collector never removes anything outside
// staging/, and a staging entry without a recognizable, freely lockable lease
// is an unknown observation that stays, exactly like unregistered files in the
// numbered cache trees.
const (
	cacheStagingDirName     = "staging"
	cacheStageBodyName      = "body"
	cacheStagePrefix        = "c-"
	cacheStageLeaseSuffix   = ".lease"
	cacheStageLeaseMaxBytes = 4096
	cacheStageKind          = "cache-capture"
)

// DefaultCacheStageGrace covers the instant between creating a lease and
// locking it. It is the same fence the payload collector applies after
// ownership has been ruled out; it never keeps a live capture alive and never
// decides ownership on its own.
const DefaultCacheStageGrace = 2 * time.Minute

// CacheCaptureStage is one optional cache capture's exclusively owned staging
// body. The owner holds an exclusive flock on the stage's lease file for the
// stage's whole life; the kernel drops it when the process exits, which is
// what lets a later nonblocking collector prove a crashed owner is gone.
// Release removes the stage's files; nothing else ever removes a stage whose
// lease is held.
type CacheCaptureStage struct {
	ID   string
	Path string // absolute staging body path; created by the capture

	mu        sync.Mutex
	leasePath string
	lease     *os.File
	root      *os.Root
	done      bool
}

// cacheStageLease identifies a stage's owner. Content is advisory detail: the
// lock on the lease file is the ownership proof, and a lease whose content
// cannot be validated keeps its stage retained.
type cacheStageLease struct {
	Version     int    `json:"version"`
	Kind        string `json:"kind"`
	PID         int    `json:"pid"`
	Host        string `json:"host,omitempty"`
	CreatedUnix int64  `json:"created_unix"`
}

// cacheCaptureStagingDir returns the staging registry directory inside the
// client cache root.
func cacheCaptureStagingDir() (string, error) {
	root, err := ArtifactCacheDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, cacheStagingDirName), nil
}

func openCacheStagingRoot(create bool) (*os.Root, string, error) {
	dir, err := cacheCaptureStagingDir()
	if err != nil {
		return nil, dir, err
	}
	if create {
		if err := os.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
			return nil, dir, err
		}
	}
	cache, err := os.OpenRoot(filepath.Dir(dir))
	if err != nil {
		return nil, dir, err
	}
	defer cache.Close()
	if create {
		if err := cache.Mkdir(cacheStagingDirName, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, dir, err
		}
	}
	info, err := cache.Lstat(cacheStagingDirName)
	if err != nil {
		return nil, dir, err
	}
	if !info.IsDir() {
		return nil, dir, fmt.Errorf("cache capture staging root %s is not a plain directory", dir)
	}
	root, err := cache.OpenRoot(cacheStagingDirName)
	return root, dir, err
}

// BeginCacheCaptureStage creates an owned capture stage: the lease file first
// (which both proves the stage ID is ours and carries ownership), locked and
// written before any body exists. The capture then creates its body at
// stage.Path — CreateBodyFile for a streamed regular file, or its own writer
// for a directory tree. The caller must call Release on every path.
func BeginCacheCaptureStage() (*CacheCaptureStage, error) {
	root, stagingDir, err := openCacheStagingRoot(true)
	if err != nil {
		return nil, err
	}
	var lease *os.File
	id := ""
	for attempt := 0; lease == nil; attempt++ {
		var raw [12]byte
		if _, err := rand.Read(raw[:]); err != nil {
			root.Close()
			return nil, err
		}
		candidate := cacheStagePrefix + hex.EncodeToString(raw[:])
		file, openErr := root.OpenFile(candidate+cacheStageLeaseSuffix, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if openErr != nil {
			if errors.Is(openErr, os.ErrExist) && attempt < 8 {
				continue
			}
			root.Close()
			return nil, fmt.Errorf("create cache capture stage lease: %w", openErr)
		}
		lease, id = file, candidate
	}
	stage := &CacheCaptureStage{
		ID:        id,
		Path:      filepath.Join(stagingDir, id, cacheStageBodyName),
		leasePath: filepath.Join(stagingDir, id+cacheStageLeaseSuffix),
		lease:     lease,
		root:      root,
	}
	if err := syscall.Flock(int(lease.Fd()), syscall.LOCK_EX); err != nil {
		stage.abandon()
		return nil, fmt.Errorf("lock cache capture stage lease: %w", err)
	}
	host, _ := os.Hostname()
	meta := cacheStageLease{Version: 1, Kind: cacheStageKind, PID: os.Getpid(), Host: host, CreatedUnix: time.Now().Unix()}
	if err := writeCacheStageLease(lease, meta); err != nil {
		stage.abandon()
		return nil, err
	}
	if err := root.Mkdir(id, 0o700); err != nil {
		stage.abandon()
		return nil, fmt.Errorf("create cache capture container: %w", err)
	}
	return stage, nil
}

func writeCacheStageLease(lease *os.File, meta cacheStageLease) error {
	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	if err := lease.Truncate(0); err != nil {
		return fmt.Errorf("write cache capture stage lease: %w", err)
	}
	if _, err := lease.WriteAt(data, 0); err != nil {
		return fmt.Errorf("write cache capture stage lease: %w", err)
	}
	if err := lease.Sync(); err != nil {
		return fmt.Errorf("sync cache capture stage lease: %w", err)
	}
	return nil
}

func readCacheStageLease(lease *os.File) (cacheStageLease, error) {
	var buffer [cacheStageLeaseMaxBytes + 1]byte
	n, err := lease.ReadAt(buffer[:], 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return cacheStageLease{}, err
	}
	if n > cacheStageLeaseMaxBytes {
		return cacheStageLease{}, fmt.Errorf("cache capture stage lease exceeds %d bytes", cacheStageLeaseMaxBytes)
	}
	var meta cacheStageLease
	if err := json.Unmarshal(buffer[:n], &meta); err != nil {
		return meta, err
	}
	if meta.Version != 1 || meta.Kind != cacheStageKind || meta.PID <= 0 || meta.CreatedUnix <= 0 {
		return meta, fmt.Errorf("unknown cache capture stage lease identity")
	}
	return meta, nil
}

// CreateBodyFile opens the stage's regular-file body for writing. Directory
// captures create stage.Path themselves (for example via CopyLocalArtifactBody).
func (s *CacheCaptureStage) CreateBodyFile() (*os.File, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return nil, errors.New("cache capture stage already released")
	}
	body, err := s.root.OpenFile(filepath.Join(s.ID, cacheStageBodyName), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create cache capture stage body: %w", err)
	}
	return body, nil
}

// abandon drops a constructor's lease before it owns a body container.
func (s *CacheCaptureStage) abandon() {
	if s.done {
		return
	}
	s.done = true
	_ = s.root.Remove(s.ID + cacheStageLeaseSuffix)
	s.unlock()
}

func (s *CacheCaptureStage) unlock() {
	if s.lease != nil {
		_ = syscall.Flock(int(s.lease.Fd()), syscall.LOCK_UN)
		_ = s.lease.Close()
		s.lease = nil
	}
	if s.root != nil {
		_ = s.root.Close()
		s.root = nil
	}
}

// Release removes this operation's body and lease before dropping ownership.
// Failed removal retains the lease record for a later explicit collection.
func (s *CacheCaptureStage) Release() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return nil
	}
	s.done = true
	leaseInfo, err := s.lease.Stat()
	if err != nil {
		s.unlock()
		return err
	}
	current, err := s.root.Lstat(s.ID + cacheStageLeaseSuffix)
	if err != nil {
		s.unlock()
		return err
	}
	if !os.SameFile(current, leaseInfo) {
		s.unlock()
		return fmt.Errorf("cache capture stage lease changed; preserving its body")
	}
	if err := removeCacheStagePath(s.root, s.ID); err != nil {
		s.unlock()
		return fmt.Errorf("remove cache capture stage %s: %w", s.ID, err)
	}
	var removeErr error
	if err := s.root.Remove(s.ID + cacheStageLeaseSuffix); err != nil && !errors.Is(err, os.ErrNotExist) {
		removeErr = fmt.Errorf("remove cache capture stage lease %s: %w", s.ID, err)
	}
	s.unlock()
	return removeErr
}

// removeCacheStagePath removes one stage path, recursing into a directory the
// stage itself wrote, and treats absence as done.
func removeCacheStagePath(root *os.Root, path string) error {
	info, err := root.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() && !info.IsDir() {
		return fmt.Errorf("cache capture body is not a regular file or directory; preserving it")
	}
	return root.RemoveAll(path)
}

// CacheStagingOptions configures explicit staging maintenance. The caller
// holds the exclusive cache lock when applying removals.
type CacheStagingOptions struct {
	Apply      bool
	StageGrace time.Duration
	Now        time.Time
}

// CacheStagingReport is the structured result of one staging pass.
type CacheStagingReport struct {
	Root            string `json:"root"`
	Applied         bool   `json:"applied"`
	Complete        bool   `json:"complete"`
	Enumerated      int    `json:"enumerated_entries"`
	Stages          int    `json:"owned_stages"`
	LiveStages      int    `json:"live_stages"`
	GraceStages     int    `json:"grace_stages"`
	AbandonedStages int    `json:"abandoned_stages"`
	AbandonedBytes  int64  `json:"abandoned_bytes"`
	RemovedStages   int    `json:"removed_stages"`
	RemovedBytes    int64  `json:"removed_bytes"`
	UnknownEntries  int    `json:"unknown_entries"`
	BytesComplete   bool   `json:"bytes_complete"`
}

func (o CacheStagingOptions) withDefaults() CacheStagingOptions {
	if o.Now.IsZero() {
		o.Now = time.Now()
	}
	if o.StageGrace <= 0 {
		o.StageGrace = DefaultCacheStageGrace
	}
	return o
}

// CollectCacheCaptureStaging classifies (and with Apply, removes) cache
// capture stages in the client cache root's staging registry. It only ever
// unlinks inside staging/, and only with positive evidence: a stage whose
// lease it can lock (its owner exited) past the stage grace. A held lease is
// a live capture and stays; entries without a recognizable, valid, freely
// lockable lease — anonymous capture temporaries from earlier clients,
// unleased bodies, damaged leases — are unknown observations that stay. The
// pass reads no body content.
func CollectCacheCaptureStaging(opts CacheStagingOptions) (*CacheStagingReport, error) {
	opts = opts.withDefaults()
	root, dir, err := openCacheStagingRoot(false)
	report := &CacheStagingReport{Root: dir, Applied: opts.Apply, Complete: true, BytesComplete: true}
	if errors.Is(err, os.ErrNotExist) {
		return report, nil
	}
	if err != nil {
		report.Complete = false
		report.BytesComplete = false
		return report, err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		report.Complete = false
		report.BytesComplete = false
		return report, err
	}
	report.Enumerated = len(entries)
	// A body and its lease share one unit. Enumeration is reserved for
	// explicit maintenance, not the artifact-delivery hot path.
	seen := make(map[string]struct{}, len(entries))
	var failures []error
	for _, entry := range entries {
		unitID := strings.TrimSuffix(entry.Name(), cacheStageLeaseSuffix)
		if _, exists := seen[unitID]; exists {
			continue
		}
		seen[unitID] = struct{}{}
		unit := cacheStagingUnit{
			id:        unitID,
			bodyPath:  unitID,
			leasePath: unitID + cacheStageLeaseSuffix,
		}
		if err := inspectCacheStagingUnit(root, opts, report, &unit); err != nil {
			failures = append(failures, err)
		}
	}
	report.Complete = len(failures) == 0
	report.BytesComplete = report.BytesComplete && report.Complete
	return report, errors.Join(failures...)
}

type cacheStagingUnit struct {
	id        string
	bodyPath  string
	leasePath string
}

func inspectCacheStagingUnit(root *os.Root, opts CacheStagingOptions, report *CacheStagingReport, unit *cacheStagingUnit) error {
	leaseInfo, leaseErr := root.Lstat(unit.leasePath)
	switch {
	case leaseErr != nil && !errors.Is(leaseErr, os.ErrNotExist):
		return fmt.Errorf("inspect cache capture stage lease %s: %w", unit.id, leaseErr)
	case leaseErr == nil && !leaseInfo.Mode().IsRegular():
		report.UnknownEntries++ // the lease path is not a regular file
		return nil
	case leaseErr == nil && !strings.HasPrefix(unit.id, cacheStagePrefix):
		report.UnknownEntries++ // not a Weft-owned stage lease
		return nil
	case leaseErr == nil:
		return inspectOwnedCacheStage(root, opts, report, unit)
	}
	_, bodyErr := root.Lstat(unit.bodyPath)
	switch {
	case errors.Is(bodyErr, os.ErrNotExist):
		return nil // released while this pass ran
	case bodyErr != nil:
		return fmt.Errorf("inspect cache capture stage body %s: %w", unit.id, bodyErr)
	}
	// A protocol capture always creates its lease before any body, so a body
	// without one was not written by this protocol: unknown custody stays.
	report.UnknownEntries++
	return nil
}

// inspectOwnedCacheStage decides one leased stage. A held lease is a live
// capture; a freely lockable lease proves the owner exited, and only the
// stage grace still fences removal (the create-to-lock instant).
func inspectOwnedCacheStage(root *os.Root, opts CacheStagingOptions, report *CacheStagingReport, unit *cacheStagingUnit) error {
	report.Stages++
	lease, err := root.OpenFile(unit.leasePath, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil // released while this pass ran
	}
	if err != nil {
		return fmt.Errorf("open cache capture stage lease %s: %w", unit.id, err)
	}
	defer lease.Close()
	bodyInfo, bodyErr := root.Lstat(unit.bodyPath)
	var bodyBytes int64
	var bodyDir bool
	switch {
	case errors.Is(bodyErr, os.ErrNotExist):
	case bodyErr != nil:
		return fmt.Errorf("inspect cache capture stage body %s: %w", unit.id, bodyErr)
	case bodyInfo.Mode().IsRegular():
		bodyBytes = bodyInfo.Size()
	case bodyInfo.IsDir():
		bodyDir = true
	default:
		report.UnknownEntries++ // not a file or directory this protocol wrote
		return nil
	}
	locked, err := tryLockPayloadLease(lease)
	if err != nil {
		return fmt.Errorf("probe cache capture stage lease %s: %w", unit.id, err)
	}
	if !locked {
		report.LiveStages++ // an active capture holds the lease
		return nil
	}
	defer func() { _ = syscall.Flock(int(lease.Fd()), syscall.LOCK_UN) }()
	lockedInfo, err := lease.Stat()
	if err != nil {
		return fmt.Errorf("stat cache capture stage lease %s: %w", unit.id, err)
	}
	if current, err := root.Lstat(unit.leasePath); err != nil || !os.SameFile(current, lockedInfo) {
		return nil // released (and unlinked) by its owner just before we locked it
	}
	if _, readErr := readCacheStageLease(lease); readErr != nil {
		// Past its name, the lease cannot prove this stage is ours: keep it.
		report.UnknownEntries++
		return nil
	}
	if age := opts.Now.Sub(lockedInfo.ModTime()); age < opts.StageGrace {
		report.GraceStages++
		return nil
	}
	if bodyDir {
		var complete bool
		bodyBytes, complete, err = cacheStageLogicalBytes(root, unit.bodyPath)
		if err != nil {
			return fmt.Errorf("measure cache capture stage %s: %w", unit.id, err)
		}
		report.BytesComplete = report.BytesComplete && complete
	}
	report.AbandonedStages++
	report.AbandonedBytes += bodyBytes
	if !opts.Apply {
		return nil
	}
	removedBytes, disposed, err := disposeCacheStage(root, unit, bodyInfo, bodyDir, lockedInfo)
	if err != nil {
		return err
	}
	if !disposed {
		// Nothing was actually disposed (another process changed the paths
		// first): the stage is an unknown observation again.
		report.AbandonedStages--
		report.AbandonedBytes -= bodyBytes
		report.UnknownEntries++
		return nil
	}
	if bodyDir {
		removedBytes = bodyBytes
	}
	report.RemovedStages++
	report.RemovedBytes += removedBytes
	return nil
}

func cacheStageLogicalBytes(root *os.Root, path string) (int64, bool, error) {
	var total int64
	complete := true
	err := fs.WalkDir(root.FS(), path, func(_ string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() {
			complete = false
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		size := info.Size()
		if size < 0 || total > int64(^uint64(0)>>1)-size {
			return fmt.Errorf("staged byte count overflow")
		}
		total += size
		return nil
	})
	return total, complete && err == nil, err
}

// disposeCacheStage removes the classified body and then its lease.
// Returned bytes are logical regular-file body bytes, not physical savings.
func disposeCacheStage(root *os.Root, unit *cacheStagingUnit, bodyInfo os.FileInfo, bodyDir bool, leaseInfo os.FileInfo) (int64, bool, error) {
	var bytes int64
	if bodyInfo != nil {
		size, ok, err := removeCacheStageFile(root, unit.bodyPath, bodyInfo, bodyDir)
		if err != nil {
			return bytes, false, fmt.Errorf("remove cache capture stage %s: %w", unit.id, err)
		}
		if !ok {
			return bytes, false, nil // changed during collection; nothing disposed
		}
		bytes = size
	}
	current, err := root.Lstat(unit.leasePath)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return bytes, true, nil
	case err != nil:
		return bytes, false, fmt.Errorf("remove cache capture stage lease %s: %w", unit.id, err)
	case !os.SameFile(current, leaseInfo):
		return bytes, false, nil // replaced by a new owner; leave it alone
	}
	if err := root.Remove(unit.leasePath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return bytes, false, fmt.Errorf("remove cache capture stage lease %s: %w", unit.id, err)
	}
	return bytes, true, nil
}

// removeCacheStageFile unlinks one classified stage file (or recursively
// removes a classified directory body) while it still names the inspected
// file. It reports the size reclaimed and whether the removal happened.
func removeCacheStageFile(root *os.Root, path string, info os.FileInfo, dir bool) (int64, bool, error) {
	current, err := root.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, true, nil // already gone
	}
	if err != nil {
		return 0, false, err
	}
	if info != nil && !os.SameFile(current, info) {
		return 0, false, nil // the path now names different bytes
	}
	if dir {
		if !current.IsDir() {
			return 0, false, nil
		}
		if err := root.RemoveAll(path); err != nil {
			return 0, false, err
		}
		return 0, true, nil
	}
	if !current.Mode().IsRegular() {
		return 0, false, nil
	}
	if err := root.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, false, err
	}
	return current.Size(), true, nil
}
