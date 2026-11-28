package logging

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	DaemonLogMaxBytes = int64(10 << 20)
	DaemonLogArchives = 3
	DaemonLogInterval = time.Second
)

type RotationOptions struct {
	MaxBytes int64
	Archives int
	Interval time.Duration
}
type rotationSink struct {
	path    string
	fd      int
	targets []int
	info    os.FileInfo
}

type StdioRotation struct {
	mu         sync.Mutex
	stop, done chan struct{}
	once       sync.Once
	options    RotationOptions
	sinks      []*rotationSink
	failure    func(error)
	halted     error
}

// Rotation is periodic, not a per-write cap: a burst can exceed MaxBytes until
// the next observation. Dup2 rebinds this process only; forked descendants keep
// their copied descriptors.
func StartDaemonStdioRotation(stdoutPath, stderrPath string) (*StdioRotation, error) {
	return StartDaemonStdioRotationWithOptions(stdoutPath, stderrPath, RotationOptions{DaemonLogMaxBytes, DaemonLogArchives, DaemonLogInterval}, nil)
}

func StartDaemonStdioRotationWithOptions(stdoutPath, stderrPath string, options RotationOptions, report func(error)) (*StdioRotation, error) {
	if options.MaxBytes <= 0 || options.Archives < 0 || options.Interval <= 0 {
		return nil, errors.New("invalid daemon log rotation options")
	}
	if report == nil {
		report = func(err error) { fmt.Fprintf(os.Stderr, "weft: daemon log rotation: %v\n", err) }
	}
	c := &StdioRotation{stop: make(chan struct{}), done: make(chan struct{}), options: options, failure: report}
	for _, binding := range []struct {
		fd   int
		path string
	}{{1, stdoutPath}, {2, stderrPath}} {
		fd, path := binding.fd, binding.path
		s, err := identifyRotationSink(fd, path)
		if err != nil {
			c.closeSinks()
			return nil, fmt.Errorf("identify daemon fd %d log sink: %w", fd, err)
		}
		if s != nil {
			c.sinks = append(c.sinks, s)
		}
	}
	if len(c.sinks) == 2 && os.SameFile(c.sinks[0].info, c.sinks[1].info) {
		if filepath.Clean(c.sinks[0].path) != filepath.Clean(c.sinks[1].path) {
			c.closeSinks()
			return nil, errors.New("stdout and stderr share an inode through different paths; refusing ambiguous rotation")
		}
		c.sinks[0].targets = append(c.sinks[0].targets, c.sinks[1].targets...)
		_ = unix.Close(c.sinks[1].fd)
		c.sinks = c.sinks[:1]
	}
	go c.loop()
	return c, nil
}

func identifyRotationSink(fd int, path string) (*rotationSink, error) {
	if path == "" {
		return nil, nil
	}
	p, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !p.Mode().IsRegular() {
		return nil, errors.New("expected path is not a regular non-symlink file")
	}
	var bound unix.Stat_t
	if err = unix.Fstat(fd, &bound); err != nil {
		return nil, err
	}
	if bound.Mode&unix.S_IFMT != unix.S_IFREG || uint64(bound.Dev) != fileDev(p) || bound.Ino != fileIno(p) {
		return nil, nil
	}
	dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return &rotationSink{path: path, fd: dup, targets: []int{fd}, info: p}, nil
}
func fileDev(i os.FileInfo) uint64 {
	if s, ok := i.Sys().(*syscall.Stat_t); ok {
		return uint64(s.Dev)
	}
	return ^uint64(0)
}
func fileIno(i os.FileInfo) uint64 {
	if s, ok := i.Sys().(*syscall.Stat_t); ok {
		return s.Ino
	}
	return ^uint64(0)
}
func (c *StdioRotation) loop() {
	defer close(c.done)
	t := time.NewTicker(c.options.Interval)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
			if err := c.rotateDue(); err != nil {
				c.failure(err)
				return
			}
		}
	}
}
func (c *StdioRotation) rotateDue() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.halted != nil {
		return c.halted
	}
	for _, s := range c.sinks {
		var st unix.Stat_t
		if err := unix.Fstat(s.fd, &st); err != nil {
			c.halted = fmt.Errorf("stat owned descriptor: %w", err)
			return c.halted
		}
		if st.Size < c.options.MaxBytes {
			continue
		}
		p, err := os.Lstat(s.path)
		if err != nil {
			c.halted = fmt.Errorf("inspect current log %q: %w", s.path, err)
			return c.halted
		}
		if !p.Mode().IsRegular() || !os.SameFile(p, s.info) || uint64(st.Dev) != fileDev(p) || st.Ino != fileIno(p) {
			c.halted = fmt.Errorf("current log %q no longer names the owned regular file; retaining descriptors", s.path)
			return c.halted
		}
		if err := c.rotate(s, p); err != nil {
			c.halted = err
			return err
		}
	}
	return nil
}

// Archive sidecars bind the fixed cross-process archive names to the archived
// inode. Names, matching uid, and old files alone never establish ownership.
func archivePath(path string, n int) string  { return fmt.Sprintf("%s.weft-archive.%d", path, n) }
func archiveOwner(path string, n int) string { return archivePath(path, n) + ".owner" }
func attest(path string, info os.FileInfo) error {
	f, e := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return e
	}
	_, w := fmt.Fprintf(f, "%d:%d\n", fileDev(info), fileIno(info))
	c := f.Close()
	return errors.Join(w, c)
}
func verifyArchive(path string, n int) (os.FileInfo, error) {
	p := archivePath(path, n)
	i, e := os.Lstat(p)
	if e != nil {
		return nil, e // only absence of the archive itself means a vacant slot
	}
	if !i.Mode().IsRegular() {
		return nil, fmt.Errorf("archive %q is not regular", p)
	}
	owner := archiveOwner(path, n)
	oi, e := os.Lstat(owner)
	if e != nil {
		return nil, fmt.Errorf("archive ownership for %q is unknown: %v", p, e)
	}
	if !oi.Mode().IsRegular() {
		return nil, fmt.Errorf("archive ownership record %q is not regular", owner)
	}
	fd, e := unix.Open(owner, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if e != nil {
		return nil, fmt.Errorf("open archive ownership for %q: %w", p, e)
	}
	f := os.NewFile(uintptr(fd), owner)
	b, re := io.ReadAll(f)
	ce := f.Close()
	if re != nil || ce != nil {
		return nil, fmt.Errorf("read archive ownership for %q: %w", p, errors.Join(re, ce))
	}
	want := fmt.Sprintf("%d:%d", fileDev(i), fileIno(i))
	if strings.TrimSpace(string(b)) != want {
		return nil, fmt.Errorf("archive ownership for %q does not match inode", p)
	}
	return i, nil
}

// clearVacantArchiveOwner retires only index metadata with no archive to attest.
// A surviving archive, an unreadable path or a non-regular sidecar is not vacant.
func clearVacantArchiveOwner(path string, n int) error {
	owner := archiveOwner(path, n)
	info, err := os.Lstat(owner)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect vacant archive ownership %q: %w", owner, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("vacant archive ownership record %q is not regular", owner)
	}
	if _, err := os.Lstat(archivePath(path, n)); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("archive slot %q is not confirmed vacant (inspect=%v)", archivePath(path, n), err)
	}
	if err := os.Remove(owner); err != nil {
		return fmt.Errorf("retire vacant archive ownership %q: %w", owner, err)
	}
	return nil
}
func restoreRotationTargets(s *rotationSink, targets []int) error {
	var st unix.Stat_t
	if err := unix.Fstat(s.fd, &st); err != nil {
		return fmt.Errorf("verify retained descriptor: %w", err)
	}
	if uint64(st.Dev) != fileDev(s.info) || st.Ino != fileIno(s.info) {
		return errors.New("retained descriptor identity changed; refusing fd restoration")
	}
	var failures []error
	for _, target := range targets {
		if err := unix.Dup2(s.fd, target); err != nil {
			failures = append(failures, fmt.Errorf("restore fd %d: %w", target, err))
		}
	}
	return errors.Join(failures...)
}

func (c *StdioRotation) rotate(s *rotationSink, old os.FileInfo) error {
	prefix := s.path + ".weft-rotate-" + strconv.Itoa(os.Getpid())
	tmp, stage := prefix+".new", prefix+".old"
	// Reject stale scratch instead of risking bytes left by an interrupted prior
	// attempt. Existing archives are validated before touching the live path.
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, old.Mode().Perm())
	if err != nil {
		return fmt.Errorf("create replacement log: %w", err)
	}
	cleanup := func() { _ = f.Close(); _ = os.Remove(tmp) }
	if err = f.Chmod(old.Mode().Perm()); err != nil {
		cleanup()
		return fmt.Errorf("preserve log mode: %w", err)
	}
	occupied := make([]bool, c.options.Archives+1)
	for n := 1; n <= c.options.Archives; n++ {
		_, e := verifyArchive(s.path, n)
		if e == nil {
			occupied[n] = true
		} else if errors.Is(e, os.ErrNotExist) {
			if err := clearVacantArchiveOwner(s.path, n); err != nil {
				cleanup()
				return err
			}
		} else {
			cleanup()
			return e
		}
	}
	if _, e := os.Lstat(stage); e == nil {
		cleanup()
		return fmt.Errorf("rotation scratch %q already exists; refusing ambiguous recovery", stage)
	} else if !errors.Is(e, os.ErrNotExist) {
		cleanup()
		return e
	}
	if err = os.Rename(s.path, stage); err != nil {
		cleanup()
		return fmt.Errorf("stage current log: %w", err)
	}
	stageInfo, e := os.Lstat(stage)
	if e != nil || !os.SameFile(stageInfo, old) {
		cleanup()
		return fmt.Errorf("staged log identity uncertain (verify=%v); bytes retained at %s", e, stage)
	}
	if err = os.Rename(tmp, s.path); err != nil {
		rb := os.Rename(stage, s.path)
		cleanup()
		return fmt.Errorf("install replacement log: %w (restore=%v)", err, rb)
	}
	newInfo, e := os.Lstat(s.path)
	var replacement unix.Stat_t
	if e == nil {
		e = unix.Fstat(int(f.Fd()), &replacement)
	}
	if e != nil || !newInfo.Mode().IsRegular() || uint64(replacement.Dev) != fileDev(newInfo) || replacement.Ino != fileIno(newInfo) {
		_ = f.Close()
		return fmt.Errorf("replacement identity uncertain: %v; replacement retained at %s", e, s.path)
	}
	redirected := make([]int, 0, len(s.targets))
	for _, target := range s.targets {
		if err = unix.Dup2(int(f.Fd()), target); err != nil {
			rb := restoreRotationTargets(s, redirected)
			_ = f.Close()
			return fmt.Errorf("redirect fd %d: %w (old-binding restore: %v); replacement retained at %s, old bytes at %s", target, err, rb, s.path, stage)
		}
		redirected = append(redirected, target)
	}
	dup, e := unix.FcntlInt(uintptr(s.targets[0]), unix.F_DUPFD_CLOEXEC, 0)
	if e != nil {
		rb := restoreRotationTargets(s, redirected)
		_ = f.Close()
		return fmt.Errorf("retain replacement descriptor: %w (old-binding restore: %v); replacement retained at %s, old bytes at %s", e, rb, s.path, stage)
	}
	_ = unix.Close(s.fd)
	s.fd = dup
	_ = f.Close()
	s.info = newInfo
	if c.options.Archives == 0 {
		if e := os.Remove(stage); e != nil {
			return fmt.Errorf("rotation committed; remove old log %s: %w", stage, e)
		}
		return nil
	}
	// Expire the oldest positively verified archive only after the current
	// pathname and every target descriptor have committed. Shift newer archives
	// with their ownership records so every rotation retains the newest history.
	if occupied[c.options.Archives] {
		if e := os.Remove(archivePath(s.path, c.options.Archives)); e != nil {
			return fmt.Errorf("rotation committed; expire oldest archive: %w; old bytes at %s", e, stage)
		}
		if e := os.Remove(archiveOwner(s.path, c.options.Archives)); e != nil {
			return fmt.Errorf("rotation committed; expire oldest archive sidecar: %w; old bytes at %s", e, stage)
		}
	}
	for slot := c.options.Archives; slot > 1; slot-- {
		if !occupied[slot-1] {
			continue
		}
		from, to := archivePath(s.path, slot-1), archivePath(s.path, slot)
		if e := os.Rename(from, to); e != nil {
			return fmt.Errorf("rotation committed; shift archive: %w; old bytes at %s", e, stage)
		}
		if e := os.Rename(archiveOwner(s.path, slot-1), archiveOwner(s.path, slot)); e != nil {
			rollback := os.Rename(to, from)
			return fmt.Errorf("rotation committed; shift archive ownership: %w (restore=%v); old bytes at %s", e, rollback, stage)
		}
	}
	archive := archivePath(s.path, 1)
	if err = os.Rename(stage, archive); err != nil {
		return fmt.Errorf("rotation committed; archive placement failed: %w (bytes retained at %s)", err, stage)
	}
	ai, e := os.Lstat(archive)
	if e != nil {
		return fmt.Errorf("rotation committed; archive verification failed: %w (bytes at %s)", e, archive)
	}
	if e = attest(archiveOwner(s.path, 1), ai); e != nil {
		return fmt.Errorf("rotation committed; archive ownership record failed: %w (bytes at %s)", e, archive)
	}
	return nil
}
func (c *StdioRotation) closeSinks() {
	for _, s := range c.sinks {
		if s.fd >= 0 {
			_ = unix.Close(s.fd)
			s.fd = -1
		}
	}
}
func (c *StdioRotation) Stop() {
	if c == nil {
		return
	}
	c.once.Do(func() { close(c.stop); <-c.done; c.mu.Lock(); c.closeSinks(); c.mu.Unlock() })
}
