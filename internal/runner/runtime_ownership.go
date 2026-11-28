package runner

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Per-job runtime generations.
//
// Every attempt of an R2-isolated job materializes its sources under one
// job-scoped root, ~/.cache/weft/jobs/<jobID>. The path, and the root inode
// a preparation reuses, are shared by every attempt of the job, so neither
// says which attempt the tree currently belongs to.
//
// Ownership is a generation fence instead. Each job has one stable sibling
// file, ~/.cache/weft/jobs/.<jobID>.runtime-generation, that is never
// unlinked or replaced. It is both the cross-process lock (flock) and the
// durable generation record naming the attempt (job, run) and the exact root
// directory (device, inode) that the attempt's preparation admitted. Source
// preparation holds the fence while it replaces the previous generation,
// records the new one, and materializes the sources. Cleanup holds the same
// fence for the whole of its validation and every destructive step, so a
// successor's preparation can never interleave with an older attempt's
// removal. The record lives outside the tree it names: it survives a removal
// that fails partway, including after the tree's contents are gone but the
// empty root could not be unlinked, and it is cleared only once the root is
// confirmed absent. A missing, unreadable or malformed record, a record
// naming another attempt, or a root that is not the recorded directory never
// authorizes deletion.
//
// Removal never follows symlinks and never resolves a mutable pathname below
// the pinned root: each directory is opened relative to its pinned parent
// with O_NOFOLLOW|O_DIRECTORY and checked against the identity just observed
// without following, restrictive (0500/0555) directories are widened with
// fchmod on their own descriptor, and entries are unlinked relative to that
// descriptor. Symlinks are unlinked, never opened; a mount point inside the
// tree is preserved and reported. Nothing outside the owned tree, including
// the jobs directory itself, changes mode.

const (
	runtimeGenerationVersion = 1
	// runtimeGenerationLimit bounds the record read; a larger file is
	// malformed.
	runtimeGenerationLimit = 4096
	// ownerWritableDirMode is added to a directory inside an owned tree so its
	// entries can be unlinked. Existing read, execute and special bits stay.
	ownerWritableDirMode = 0o700
	runtimeFencePoll     = 20 * time.Millisecond
	runtimeFenceSuffix   = ".runtime-generation"
)

var (
	// ErrOwnershipUnknown reports that a runtime tree's generation cannot be
	// positively established. The tree is preserved.
	ErrOwnershipUnknown = errors.New("runtime tree ownership is unknown")
	// ErrOwnershipMismatch reports that the runtime root now belongs to a
	// different generation than the attempt requesting cleanup: a newer
	// attempt re-prepared it, or the recorded directory was replaced. The
	// tree is preserved.
	ErrOwnershipMismatch = errors.New("runtime tree belongs to a different generation")
	// ErrRuntimeFenceBusy reports that another holder kept the job's
	// generation fence past the bounded wait. Nothing was changed.
	ErrRuntimeFenceBusy = errors.New("runtime generation fence is busy")
	// ErrRuntimeRootAbsent reports that legacy retirement found no root.
	ErrRuntimeRootAbsent = errors.New("runtime root is absent")
	// ErrSkipRuntimeSubtree lets a legacy-retirement verifier skip a
	// directory's contents.
	ErrSkipRuntimeSubtree = errors.New("skip runtime subtree")
)

// runtimeFenceWait bounds every wait for a job's generation fence, so neither
// the runner loop nor a publication worker blocks indefinitely behind another
// holder.
var runtimeFenceWait = 2 * time.Second

// Test seams; nil in production.
var (
	// runtimeCleanupValidated runs while cleanup holds the fence, after the
	// generation was validated and before any destructive operation.
	runtimeCleanupValidated func(jobID int64)
	// runtimeBeforeOpenDir runs after an entry was classified as a directory
	// without following links and before it is opened.
	runtimeBeforeOpenDir func(path string)
)

// AttemptOwnership names the attempt whose generation a cleanup releases.
type AttemptOwnership struct {
	JobID int64
	RunID int64
}

// RootIdentity is the (device, inode) identity of a runtime root directory.
type RootIdentity struct {
	Dev uint64
	Ino uint64
}

func (id RootIdentity) String() string {
	return strconv.FormatUint(id.Dev, 10) + ":" + strconv.FormatUint(id.Ino, 10)
}

// ParseRootIdentity parses the DEV:INO form produced by RootIdentity.String.
func ParseRootIdentity(text string) (RootIdentity, error) {
	devText, inoText, ok := strings.Cut(strings.TrimSpace(text), ":")
	if !ok {
		return RootIdentity{}, fmt.Errorf("root identity %q is not DEV:INO", text)
	}
	dev, err := strconv.ParseUint(devText, 10, 64)
	if err != nil {
		return RootIdentity{}, fmt.Errorf("root identity %q: device: %w", text, err)
	}
	ino, err := strconv.ParseUint(inoText, 10, 64)
	if err != nil || ino == 0 {
		return RootIdentity{}, fmt.Errorf("root identity %q: invalid inode", text)
	}
	return RootIdentity{Dev: dev, Ino: ino}, nil
}

// RuntimeGeneration is the recorded owner of a job's runtime root.
type RuntimeGeneration struct {
	Owner        AttemptOwnership
	Root         RootIdentity
	PreparedUnix int64
}

type runtimeGenerationRecord struct {
	Version      int    `json:"version"`
	JobID        int64  `json:"job_id"`
	RunID        int64  `json:"run_id"`
	RootDev      uint64 `json:"root_dev"`
	RootIno      uint64 `json:"root_ino"`
	PreparedUnix int64  `json:"prepared_unix"`
}

func (rec runtimeGenerationRecord) root() RootIdentity {
	return RootIdentity{Dev: rec.RootDev, Ino: rec.RootIno}
}

func runtimeJobsDir() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, ".cache", "weft", "jobs")
}

// PerJobRuntimeRoot returns the job-scoped runtime root for jobID, or ""
// when the home directory cannot be determined.
func PerJobRuntimeRoot(jobID int64) string {
	jobs := runtimeJobsDir()
	if jobs == "" || jobID <= 0 {
		return ""
	}
	return filepath.Join(jobs, strconv.FormatInt(jobID, 10))
}

// runtimeFence is a held generation fence for one job.
type runtimeFence struct {
	jobID    int64
	name     string // decimal job ID: the root's entry name in jobsPath
	jobsPath string
	jobs     *os.File
	lock     *os.File
}

func acquireRuntimeFence(jobID int64) (*runtimeFence, error) {
	jobsPath := runtimeJobsDir()
	if jobID <= 0 || jobsPath == "" {
		return nil, fmt.Errorf("runtime generation fence for job %d: no per-job runtime namespace", jobID)
	}
	if err := os.MkdirAll(jobsPath, 0o755); err != nil {
		return nil, fmt.Errorf("create per-job runtime namespace: %w", err)
	}
	jobs, err := os.OpenFile(jobsPath, os.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open per-job runtime namespace: %w", err)
	}
	name := strconv.FormatInt(jobID, 10)
	lockName := "." + name + runtimeFenceSuffix
	lockFd, err := unix.Openat(int(jobs.Fd()), lockName, unix.O_RDWR|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		jobs.Close()
		return nil, fmt.Errorf("open runtime generation fence for job %d: %w", jobID, err)
	}
	lock := os.NewFile(uintptr(lockFd), filepath.Join(jobsPath, lockName))
	fence := &runtimeFence{jobID: jobID, name: name, jobsPath: jobsPath, jobs: jobs, lock: lock}
	deadline := time.Now().Add(runtimeFenceWait)
	for {
		err := unix.Flock(lockFd, unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return fence, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			fence.close()
			return nil, fmt.Errorf("acquire runtime generation fence for job %d: %w", jobID, err)
		}
		if !time.Now().Before(deadline) {
			fence.close()
			return nil, fmt.Errorf("%w: job %d is being prepared, cleaned up or retired by another holder", ErrRuntimeFenceBusy, jobID)
		}
		time.Sleep(runtimeFencePoll)
	}
}

func (f *runtimeFence) close() {
	f.lock.Close()
	f.jobs.Close()
}

// release unlocks and closes the fence. The file stays: unlinking it would
// let a new caller lock a different inode while a waiter holds the original.
func (f *runtimeFence) release() {
	_ = unix.Flock(int(f.lock.Fd()), unix.LOCK_UN)
	f.close()
}

func (f *runtimeFence) rootPath() string { return filepath.Join(f.jobsPath, f.name) }

// readRecord returns the job's generation record. An empty record (never
// prepared with an attempt identity, or cleared after removal) reports
// present=false. Anything else unreadable is ErrOwnershipUnknown.
func (f *runtimeFence) readRecord() (runtimeGenerationRecord, bool, error) {
	var rec runtimeGenerationRecord
	info, err := f.lock.Stat()
	if err != nil {
		return rec, false, fmt.Errorf("%w: inspect generation record: %w", ErrOwnershipUnknown, err)
	}
	if !info.Mode().IsRegular() {
		return rec, false, fmt.Errorf("%w: generation record %s is not a regular file", ErrOwnershipUnknown, f.lock.Name())
	}
	size := info.Size()
	if size == 0 {
		return rec, false, nil
	}
	if size > runtimeGenerationLimit {
		return rec, false, fmt.Errorf("%w: generation record %s is oversized", ErrOwnershipUnknown, f.lock.Name())
	}
	data := make([]byte, size)
	if n, err := f.lock.ReadAt(data, 0); n != len(data) {
		return rec, false, fmt.Errorf("%w: read generation record %s: %v", ErrOwnershipUnknown, f.lock.Name(), err)
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		return rec, false, fmt.Errorf("%w: malformed generation record %s: %w", ErrOwnershipUnknown, f.lock.Name(), err)
	}
	if rec.Version != runtimeGenerationVersion || rec.JobID != f.jobID || rec.RunID <= 0 || rec.RootIno == 0 {
		return rec, false, fmt.Errorf("%w: generation record %s names no attempt of job %d", ErrOwnershipUnknown, f.lock.Name(), f.jobID)
	}
	return rec, true, nil
}

// writeRecord replaces the record; nil clears it. A torn write reads back as
// malformed, which preserves the tree.
func (f *runtimeFence) writeRecord(rec *runtimeGenerationRecord) error {
	var data []byte
	if rec != nil {
		encoded, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		data = append(encoded, '\n')
	}
	if err := f.lock.Truncate(0); err != nil {
		return fmt.Errorf("clear generation record: %w", err)
	}
	if len(data) > 0 {
		if _, err := f.lock.WriteAt(data, 0); err != nil {
			return fmt.Errorf("write generation record: %w", err)
		}
	}
	return f.lock.Sync()
}

// openRoot pins the job's runtime root relative to the jobs directory. A
// symlink or non-directory at the name is refused, never followed.
func (f *runtimeFence) openRoot() (*os.File, RootIdentity, error) {
	fd, err := unix.Openat(int(f.jobs.Fd()), f.name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, RootIdentity{}, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		unix.Close(fd)
		return nil, RootIdentity{}, err
	}
	return os.NewFile(uintptr(fd), f.rootPath()), RootIdentity{Dev: uint64(st.Dev), Ino: st.Ino}, nil
}

// removeEmptyRoot unlinks the emptied root relative to the jobs directory.
// rmdir removes only an empty directory, so it cannot destroy content that
// appeared at the name after the tree was emptied.
func (f *runtimeFence) removeEmptyRoot() error {
	err := unix.Unlinkat(int(f.jobs.Fd()), f.name, unix.AT_REMOVEDIR)
	if err == nil || errors.Is(err, unix.ENOENT) {
		return nil
	}
	return &fs.PathError{Op: "remove", Path: f.rootPath(), Err: err}
}

// removeRoot removes the pinned root's whole tree and then the root itself,
// provided the root is still the directory identified by want.
func (f *runtimeFence) removeRoot(want RootIdentity) error {
	dir, id, err := f.openRoot()
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return &fs.PathError{Op: "open", Path: f.rootPath(), Err: err}
	}
	if id != want {
		dir.Close()
		return fmt.Errorf("%w: %s is now inode %s, not %s", ErrOwnershipMismatch, f.rootPath(), id, want)
	}
	err = clearRuntimeDir(dir, id.Dev)
	if closeErr := dir.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return f.removeEmptyRoot()
}

// PrepareRuntimeGeneration admits attempt jobID/runID as the generation of
// the job's per-job runtime root and runs prepare (source materialization)
// while holding the job's generation fence. The previous generation's tree,
// whichever attempt it belonged to, is replaced first, exactly as a
// re-dispatch always replaced the single-use per-job tree; restrictive
// directories in it no longer make that replacement fail. The new record is
// written before prepare runs, so an older attempt's pending cleanup can
// never claim the new tree. A runID of zero records no owner: cleanup then
// preserves the tree. When prepare fails, the partial generation is
// discarded. A busy fence is a retryable preflight failure.
func PrepareRuntimeGeneration(jobID, runID int64, prepare func() error) error {
	fence, err := acquireRuntimeFence(jobID)
	if err != nil {
		if errors.Is(err, ErrRuntimeFenceBusy) {
			return MarkRetryablePreflight(err)
		}
		return err
	}
	defer fence.release()
	if err := unix.Mkdirat(int(fence.jobs.Fd()), fence.name, 0o755); err != nil && !errors.Is(err, unix.EEXIST) {
		return fmt.Errorf("create per-job runtime root %s: %w", fence.rootPath(), err)
	}
	root, id, err := fence.openRoot()
	if err != nil {
		return fmt.Errorf("pin per-job runtime root %s without following links: %w", fence.rootPath(), err)
	}
	err = clearRuntimeDir(root, id.Dev)
	if closeErr := root.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("replace previous runtime generation of job %d: %w", jobID, err)
	}
	var rec *runtimeGenerationRecord
	if runID > 0 {
		rec = &runtimeGenerationRecord{
			Version: runtimeGenerationVersion, JobID: jobID, RunID: runID,
			RootDev: id.Dev, RootIno: id.Ino, PreparedUnix: time.Now().Unix(),
		}
	} else {
		slog.Warn("per-job runtime root prepared without an attempt identity; its cleanup will preserve it",
			"component", "runner", "job_id", jobID, "root", fence.rootPath())
	}
	if err := fence.writeRecord(rec); err != nil {
		return fmt.Errorf("record runtime generation for job %d: %w", jobID, err)
	}
	if prepareErr := prepare(); prepareErr != nil {
		if err := fence.removeRoot(id); err != nil {
			slog.Warn("discard partial runtime generation", "component", "runner",
				"job_id", jobID, "run_id", runID, "root", fence.rootPath(), "error", err)
		} else if err := fence.writeRecord(nil); err != nil {
			slog.Warn("clear discarded runtime generation record", "component", "runner",
				"job_id", jobID, "run_id", runID, "error", err)
		}
		return prepareErr
	}
	return nil
}

// RemoveRuntimeGeneration removes the job-scoped runtime root, including
// nested restrictive 0500/0555 directories, only while the job's generation
// record names attempt own and the root is the exact directory that attempt's
// preparation admitted. The fence is held from validation through the final
// unlink, so a successor's preparation waits rather than interleaving.
// Confirmed absence is success. Every refusal preserves the tree and returns
// the reason; a failure partway keeps the record, so a retry re-verifies the
// same generation.
func RemoveRuntimeGeneration(root string, own AttemptOwnership) error {
	if own.JobID <= 0 || own.RunID <= 0 {
		return fmt.Errorf("%w: cleanup of %s names no attempt (job=%d run=%d); preserving it", ErrOwnershipUnknown, root, own.JobID, own.RunID)
	}
	if want := PerJobRuntimeRoot(own.JobID); want == "" || filepath.Clean(root) != want {
		return fmt.Errorf("%w: %s is not job %d's per-job runtime root %q; preserving it", ErrOwnershipUnknown, root, own.JobID, want)
	}
	fence, err := acquireRuntimeFence(own.JobID)
	if err != nil {
		return err
	}
	defer fence.release()
	rec, present, recErr := fence.readRecord()
	dir, id, err := fence.openRoot()
	if errors.Is(err, unix.ENOENT) {
		// Nothing of this generation remains. A record still naming it is
		// left over from a removal interrupted after the final unlink.
		if recErr == nil && present && rec.RunID == own.RunID {
			if err := fence.writeRecord(nil); err != nil {
				slog.Warn("clear removed runtime generation record", "component", "runner",
					"job_id", own.JobID, "run_id", own.RunID, "error", err)
			}
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w: open %s without following links: %w; preserving it", ErrOwnershipUnknown, fence.rootPath(), err)
	}
	defer dir.Close()
	switch {
	case recErr != nil:
		return fmt.Errorf("%s: %w; preserving it", fence.rootPath(), recErr)
	case !present:
		return fmt.Errorf("%w: %s has no generation record (prepared before generation fencing, or without a run ID); preserving it",
			ErrOwnershipUnknown, fence.rootPath())
	case rec.RunID != own.RunID:
		return fmt.Errorf("%w: %s is generation %d/%d, not %d/%d; preserving it",
			ErrOwnershipMismatch, fence.rootPath(), rec.JobID, rec.RunID, own.JobID, own.RunID)
	case rec.root() != id:
		return fmt.Errorf("%w: %s is inode %s, not the root %s prepared for attempt %d/%d; preserving the replacement",
			ErrOwnershipMismatch, fence.rootPath(), id, rec.root(), own.JobID, own.RunID)
	}
	if runtimeCleanupValidated != nil {
		runtimeCleanupValidated(own.JobID)
	}
	if err := clearRuntimeDir(dir, id.Dev); err != nil {
		return fmt.Errorf("remove runtime generation %d/%d: %w", own.JobID, own.RunID, err)
	}
	if err := fence.removeEmptyRoot(); err != nil {
		return fmt.Errorf("remove runtime generation %d/%d: %w", own.JobID, own.RunID, err)
	}
	if err := fence.writeRecord(nil); err != nil {
		// The root is gone; a retry confirms absence and clears the record.
		slog.Warn("clear removed runtime generation record", "component", "runner",
			"job_id", own.JobID, "run_id", own.RunID, "error", err)
	}
	return nil
}

// ReadRuntimeGeneration returns the recorded generation of the job's runtime
// root under its fence; ok is false when no generation is recorded.
func ReadRuntimeGeneration(jobID int64) (gen RuntimeGeneration, ok bool, err error) {
	fence, err := acquireRuntimeFence(jobID)
	if err != nil {
		return gen, false, err
	}
	defer fence.release()
	rec, present, err := fence.readRecord()
	if err != nil || !present {
		return gen, false, err
	}
	return RuntimeGeneration{
		Owner:        AttemptOwnership{JobID: rec.JobID, RunID: rec.RunID},
		Root:         rec.root(),
		PreparedUnix: rec.PreparedUnix,
	}, true, nil
}

// clearRuntimeDir removes every entry below the open directory dir, which
// must lie on device dev. Directories are widened on their own descriptors
// before their entries are unlinked; nothing is reached through a path.
func clearRuntimeDir(dir *os.File, dev uint64) error {
	fd := int(dir.Fd())
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return &fs.PathError{Op: "stat", Path: dir.Name(), Err: err}
	}
	if perm := uint32(st.Mode) & 0o7777; perm&ownerWritableDirMode != ownerWritableDirMode {
		if err := unix.Fchmod(fd, perm|ownerWritableDirMode); err != nil {
			return &fs.PathError{Op: "chmod", Path: dir.Name(), Err: err}
		}
	}
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return err
	}
	for _, name := range names {
		var entry unix.Stat_t
		if err := unix.Fstatat(fd, name, &entry, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if errors.Is(err, unix.ENOENT) {
				continue
			}
			return &fs.PathError{Op: "lstat", Path: filepath.Join(dir.Name(), name), Err: err}
		}
		flags := 0
		if entry.Mode&unix.S_IFMT == unix.S_IFDIR {
			child, err := openRuntimeChildDir(fd, dir.Name(), name, &entry, dev)
			if err != nil {
				return err
			}
			err = clearRuntimeDir(child, dev)
			if closeErr := child.Close(); err == nil {
				err = closeErr
			}
			if err != nil {
				return err
			}
			flags = unix.AT_REMOVEDIR
		}
		// Files, symlinks and special nodes are unlinked, never opened.
		if err := unix.Unlinkat(fd, name, flags); err != nil && !errors.Is(err, unix.ENOENT) {
			return &fs.PathError{Op: "remove", Path: filepath.Join(dir.Name(), name), Err: err}
		}
	}
	return nil
}

// openRuntimeChildDir opens an entry that fstatat (without following) just
// classified as want. A symlink or other object substituted at the name in
// between is refused, never followed, and so is a mount point.
func openRuntimeChildDir(parentFd int, parentPath, name string, want *unix.Stat_t, dev uint64) (*os.File, error) {
	if uint64(want.Dev) != dev {
		return nil, fmt.Errorf("%s is a mount point on another filesystem; preserving it", filepath.Join(parentPath, name))
	}
	if runtimeBeforeOpenDir != nil {
		runtimeBeforeOpenDir(filepath.Join(parentPath, name))
	}
	fd, err := unix.Openat(parentFd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: filepath.Join(parentPath, name), Err: err}
	}
	var got unix.Stat_t
	if err := unix.Fstat(fd, &got); err != nil {
		unix.Close(fd)
		return nil, &fs.PathError{Op: "stat", Path: filepath.Join(parentPath, name), Err: err}
	}
	if got.Dev != want.Dev || got.Ino != want.Ino {
		unix.Close(fd)
		return nil, fmt.Errorf("%s changed while it was being inspected; preserving it", filepath.Join(parentPath, name))
	}
	return os.NewFile(uintptr(fd), filepath.Join(parentPath, name)), nil
}

// RuntimeEntry is one entry of a runtime tree observed without following
// links during legacy retirement.
type RuntimeEntry struct {
	// Path is slash-separated and relative to the runtime root.
	Path       string
	Mode       fs.FileMode
	Size       int64
	LinkTarget string
	open       func() (*os.File, error)
}

// Open opens a regular-file entry relative to its pinned parent without
// following links, refusing an object substituted since it was observed.
func (e RuntimeEntry) Open() (*os.File, error) {
	if e.open == nil {
		return nil, fmt.Errorf("%s is not a regular file", e.Path)
	}
	return e.open()
}

func runtimeEntryMode(st *unix.Stat_t) fs.FileMode {
	mode := fs.FileMode(uint32(st.Mode) & 0o777)
	switch uint32(st.Mode) & unix.S_IFMT {
	case unix.S_IFDIR:
		mode |= fs.ModeDir
	case unix.S_IFLNK:
		mode |= fs.ModeSymlink
	case unix.S_IFREG:
	default:
		mode |= fs.ModeIrregular
	}
	return mode
}

// walkRuntimeDir visits every entry below dir in name order, pre-order and
// read-only: no mode changes, no followed links.
func walkRuntimeDir(dir *os.File, rel string, dev uint64, visit func(RuntimeEntry) error) error {
	fd := int(dir.Fd())
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, name := range names {
		var st unix.Stat_t
		if err := unix.Fstatat(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return &fs.PathError{Op: "lstat", Path: filepath.Join(dir.Name(), name), Err: err}
		}
		entry := RuntimeEntry{Path: path.Join(rel, name), Mode: runtimeEntryMode(&st), Size: st.Size}
		switch entry.Mode.Type() {
		case fs.ModeDir:
			if err := visit(entry); err != nil {
				if errors.Is(err, ErrSkipRuntimeSubtree) {
					continue
				}
				return err
			}
			child, err := openRuntimeChildDir(fd, dir.Name(), name, &st, dev)
			if err != nil {
				return err
			}
			err = walkRuntimeDir(child, entry.Path, dev, visit)
			child.Close()
			if err != nil {
				return err
			}
			continue
		case fs.ModeSymlink:
			buf := make([]byte, 4096)
			n, err := unix.Readlinkat(fd, name, buf)
			if err == nil && n == len(buf) {
				err = unix.ENAMETOOLONG
			}
			if err != nil {
				return &fs.PathError{Op: "readlink", Path: filepath.Join(dir.Name(), name), Err: err}
			}
			entry.LinkTarget = string(buf[:n])
		case 0:
			want, parentPath := st, dir.Name()
			entry.open = func() (*os.File, error) {
				ffd, err := unix.Openat(fd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
				if err != nil {
					return nil, &fs.PathError{Op: "open", Path: filepath.Join(parentPath, name), Err: err}
				}
				var got unix.Stat_t
				if err := unix.Fstat(ffd, &got); err != nil || got.Dev != want.Dev || got.Ino != want.Ino {
					unix.Close(ffd)
					return nil, fmt.Errorf("%s changed while it was being verified", filepath.Join(parentPath, name))
				}
				return os.NewFile(uintptr(ffd), filepath.Join(parentPath, name)), nil
			}
		}
		if err := visit(entry); err != nil && !errors.Is(err, ErrSkipRuntimeSubtree) {
			return err
		}
	}
	return nil
}

// LegacyRuntimeRetirement describes an operator-requested retirement of a
// runtime root that no generation owns (prepared before generation fencing).
type LegacyRuntimeRetirement struct {
	JobID int64
	// Root is the audited exact identity of the root directory.
	Root RootIdentity
	// Holds reports an active execution, publication or dependency hold. It
	// runs under the job's generation fence.
	Holds func() error
	// Verify is called for every entry, read-only, under the fence; it may
	// return ErrSkipRuntimeSubtree for a directory.
	Verify func(RuntimeEntry) error
	// Complete runs after the walk, before any removal.
	Complete func() error
	// Apply removes the verified root; otherwise retirement only verifies.
	Apply bool
}

// RetireLegacyRuntimeRoot verifies and (with Apply) removes a legacy runtime
// root while holding the job's generation fence, so no preparation can
// interleave. It refuses unless the job has no generation record, the root is
// exactly req.Root, Holds reports nothing, and every Verify call and Complete
// succeed. It never writes a generation record.
func RetireLegacyRuntimeRoot(req LegacyRuntimeRetirement) error {
	if req.JobID <= 0 || req.Root.Ino == 0 || req.Verify == nil {
		return errors.New("legacy retirement needs a job, an audited root identity and a verifier")
	}
	fence, err := acquireRuntimeFence(req.JobID)
	if err != nil {
		return err
	}
	defer fence.release()
	rec, present, err := fence.readRecord()
	if err != nil {
		return fmt.Errorf("job %d: %w", req.JobID, err)
	}
	if present {
		return fmt.Errorf("%w: %s is generation %d/%d; an owned generation is released by that attempt's publication cleanup, not legacy retirement",
			ErrOwnershipMismatch, fence.rootPath(), rec.JobID, rec.RunID)
	}
	dir, id, err := fence.openRoot()
	if errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("%w: %s", ErrRuntimeRootAbsent, fence.rootPath())
	}
	if err != nil {
		return fmt.Errorf("%w: open %s without following links: %w", ErrOwnershipUnknown, fence.rootPath(), err)
	}
	defer dir.Close()
	if id != req.Root {
		return fmt.Errorf("%w: %s is inode %s, not the audited root %s", ErrOwnershipMismatch, fence.rootPath(), id, req.Root)
	}
	if req.Holds != nil {
		if err := req.Holds(); err != nil {
			return err
		}
	}
	if err := walkRuntimeDir(dir, "", id.Dev, req.Verify); err != nil {
		return err
	}
	if req.Complete != nil {
		if err := req.Complete(); err != nil {
			return err
		}
	}
	if !req.Apply {
		return nil
	}
	return fence.removeRoot(id)
}
