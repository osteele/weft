package agentdeploy

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// The fixture target has neither a native source build nor on-demand builders
// (those exist only for linux/amd64), so every fallback in these tests fails
// locally instead of compiling the repository or contacting a builder.
const (
	foreignFixtureGOOS   = "linux"
	foreignFixtureGOARCH = "ppc64le"
	buildCacheHelperEnv  = "WEFT_AGENTDEPLOY_HELPER"
)

// Captured before any test swaps HOME, so the fixture compile keeps using the
// developer's warm Go build cache.
var buildCacheTestBaseEnv = os.Environ()

var foreignFixture struct {
	once  sync.Once
	bytes []byte
	err   error
}

// foreignAgentFixture returns a real cross-compiled executable whose Go build
// metadata names the agent main package and the fixture target. Call it before
// newBundleTestEnv.
func foreignAgentFixture(t *testing.T) []byte {
	t.Helper()
	if runtime.GOOS == foreignFixtureGOOS && runtime.GOARCH == foreignFixtureGOARCH {
		t.Skip("the fixture target must not be this host's native target")
	}
	foreignFixture.once.Do(func() {
		foreignFixture.bytes, foreignFixture.err = compileForeignAgentFixture()
	})
	if foreignFixture.err != nil {
		t.Fatal(foreignFixture.err)
	}
	return foreignFixture.bytes
}

func compileForeignAgentFixture() ([]byte, error) {
	goPath, err := exec.LookPath("go")
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "weft-agent-fixture-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	if err := os.MkdirAll(filepath.Join(dir, "cmd", "agent"), 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module github.com/osteele/weft\n\ngo 1.23\n"), 0o644); err != nil {
		return nil, err
	}
	source := "package main\n\nfunc main() {}\n"
	if err := os.WriteFile(filepath.Join(dir, "cmd", "agent", "main.go"), []byte(source), 0o644); err != nil {
		return nil, err
	}
	output := filepath.Join(dir, "weft-agent")
	cmd := exec.Command(goPath, "build", "-o", output, "./cmd/agent")
	cmd.Dir = dir
	cmd.Env = append(append([]string{}, buildCacheTestBaseEnv...),
		"GOTOOLCHAIN=local", "CGO_ENABLED=0", "GOOS="+foreignFixtureGOOS, "GOARCH="+foreignFixtureGOARCH)
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("cross-compile agent fixture: %v\n%s", err, out)
	}
	return os.ReadFile(output)
}

func shortenBuildLockWait(t *testing.T, wait time.Duration) {
	t.Helper()
	originalWait, originalPoll := buildLockWait, buildLockPoll
	buildLockWait, buildLockPoll = wait, 10*time.Millisecond
	t.Cleanup(func() { buildLockWait, buildLockPoll = originalWait, originalPoll })
}

// testHelperProcess is this test binary re-executed in one helper mode, so lock
// ownership is held by a genuinely separate process.
type testHelperProcess struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser // retained so the pipe stays open until kill
	lines  chan string
	stderr *bytes.Buffer
	exited bool
}

func startTestHelperProcess(t *testing.T, mode string, env ...string) *testHelperProcess {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestBuildCacheHelperProcess$")
	cmd.Env = append(append(os.Environ(), buildCacheHelperEnv+"="+mode), env...)
	stderr := &bytes.Buffer{}
	cmd.Stderr = stderr
	// Never written: helpers block on stdin until they are killed.
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	h := &testHelperProcess{cmd: cmd, stdin: stdin, lines: make(chan string, 64), stderr: stderr}
	go func() {
		defer close(h.lines)
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			h.lines <- scanner.Text()
		}
	}()
	t.Cleanup(h.kill)
	return h
}

func (h *testHelperProcess) await(t *testing.T, prefix string) string {
	t.Helper()
	timeout := time.After(time.Minute)
	for {
		select {
		case line, ok := <-h.lines:
			if !ok {
				h.kill()
				t.Fatalf("helper exited before reporting %q: %s", prefix, h.stderr.String())
			}
			if rest, found := strings.CutPrefix(line, prefix); found {
				return rest
			}
		case <-timeout:
			t.Fatalf("helper did not report %q within a minute", prefix)
		}
	}
}

// kill ends the helper with SIGKILL, so none of its deferred release or cleanup
// code runs; only the kernel can release what it held.
func (h *testHelperProcess) kill() {
	if h.exited {
		return
	}
	h.exited = true
	_ = h.cmd.Process.Kill()
	for range h.lines {
	}
	_ = h.cmd.Wait()
	_ = h.stdin.Close()
}

func TestBuildCacheHelperProcess(t *testing.T) {
	mode := os.Getenv(buildCacheHelperEnv)
	if mode == "" {
		return
	}
	switch mode {
	case "hold-lock":
		lock, err := acquireBuildLock(os.Getenv("WEFT_AGENTDEPLOY_LOCK_TARGET"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Println("locked")
		_, _ = io.Copy(io.Discard, os.Stdin)
		_ = lock.Close()
	case "stall-extract":
		fixture, err := os.ReadFile(os.Getenv("WEFT_AGENTDEPLOY_FIXTURE"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		SetExtractFunc(func(_, _, _, outputPath string) error {
			if err := os.WriteFile(outputPath, fixture[:len(fixture)/2], 0o755); err != nil {
				return err
			}
			fmt.Println("staged " + outputPath)
			_, _ = io.Copy(io.Discard, os.Stdin)
			return errors.New("helper released before completing extraction")
		})
		if _, err := EnsureBuilt(os.Getenv("WEFT_AGENTDEPLOY_VERSION"), foreignFixtureGOOS, foreignFixtureGOARCH); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode %q\n", mode)
		os.Exit(2)
	}
	os.Exit(0)
}

func TestBuildLockExcludesLiveOwnerProcessAndKernelReleasesOnDeath(t *testing.T) {
	target := filepath.Join(t.TempDir(), "weft-agent")
	const wait = 300 * time.Millisecond
	shortenBuildLockWait(t, wait)

	owner := startTestHelperProcess(t, "hold-lock", "WEFT_AGENTDEPLOY_LOCK_TARGET="+target)
	owner.await(t, "locked")
	heldInode, err := os.Stat(target + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	// Age the file far beyond any grace window: neither age nor contents may
	// let a contender in while the owner lives.
	old := time.Now().Add(-24 * time.Hour)
	if err := os.Chtimes(target+".lock", old, old); err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	if contender, err := acquireBuildLock(target); err == nil {
		_ = contender.Close()
		t.Fatal("contender acquired the build lock while the owner process was alive")
	}
	if elapsed := time.Since(started); elapsed < wait {
		t.Fatalf("contender gave up after %s, before the %s bound", elapsed, wait)
	}

	owner.kill()
	successor, err := acquireBuildLock(target)
	if err != nil {
		t.Fatalf("kernel did not release the killed owner's lock: %v", err)
	}
	defer successor.Close()
	afterInode, err := os.Stat(target + ".lock")
	if err != nil {
		t.Fatalf("lock file disappeared across owner death: %v", err)
	}
	if !os.SameFile(heldInode, afterInode) {
		t.Fatal("successor locked a different inode than the dead owner held")
	}
}

func TestBuildLockReleaseKeepsWaitersOnOneInode(t *testing.T) {
	target := filepath.Join(t.TempDir(), "weft-agent")
	shortenBuildLockWait(t, 200*time.Millisecond)

	first, err := acquireBuildLock(target)
	if err != nil {
		t.Fatal(err)
	}
	original, err := os.Stat(target + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	// A waiter can already hold a descriptor when the owner releases.
	waiting, err := os.OpenFile(target+".lock", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer waiting.Close()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(waiting.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("waiter could not take the released lock: %v", err)
	}
	if contender, err := acquireBuildLock(target); err == nil {
		_ = contender.Close()
		t.Fatal("new arrival bypassed the waiter holding the original inode")
	}
	if err := waiting.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := acquireBuildLock(target)
	if err != nil {
		t.Fatalf("reacquire after release: %v", err)
	}
	defer again.Close()
	current, err := os.Stat(target + ".lock")
	if err != nil || !os.SameFile(original, current) {
		t.Fatalf("release/reacquire split the lock inode (stat error %v)", err)
	}
}

func TestEnsureBuiltContenderNeverSeesPartialExtraction(t *testing.T) {
	fixture := foreignAgentFixture(t)
	newBundleTestEnv(t)
	shortenBuildLockWait(t, 300*time.Millisecond)
	const version = "partial-publication"
	path := CachePath(version, foreignFixtureGOOS, foreignFixtureGOARCH)

	halfWritten := make(chan string, 1)
	finish := make(chan struct{})
	var calls atomic.Int32
	restore := SetExtractFunc(func(_, _, _, outputPath string) error {
		calls.Add(1)
		file, err := os.OpenFile(outputPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o755)
		if err != nil {
			return err
		}
		defer file.Close()
		half := len(fixture) / 2
		if _, err := file.Write(fixture[:half]); err != nil {
			return err
		}
		halfWritten <- outputPath
		<-finish
		_, err = file.Write(fixture[half:])
		return err
	})
	defer restore()

	type result struct {
		path string
		err  error
	}
	ownerDone := make(chan result, 1)
	go func() {
		got, err := EnsureBuilt(version, foreignFixtureGOOS, foreignFixtureGOARCH)
		ownerDone <- result{got, err}
	}()
	var staged string
	select {
	case staged = <-halfWritten:
	case <-time.After(time.Minute):
		t.Fatal("owner never started extracting")
	}

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		close(finish)
		t.Fatalf("cache entry is visible while extraction is half written (stat error %v)", err)
	}
	if got, err := EnsureBuilt(version, foreignFixtureGOOS, foreignFixtureGOARCH); err == nil {
		close(finish)
		t.Fatalf("contender returned %s while the owner was still extracting", got)
	}
	close(finish)

	owner := <-ownerDone
	if owner.err != nil {
		t.Fatalf("owner EnsureBuilt: %v", owner.err)
	}
	if published, err := os.ReadFile(owner.path); err != nil || !bytes.Equal(published, fixture) {
		t.Fatalf("published bytes differ from the complete extraction (read error %v)", err)
	}
	if _, err := os.Stat(filepath.Dir(staged)); !os.IsNotExist(err) {
		t.Fatalf("owner's staging survived publication (stat error %v)", err)
	}
	if got, err := EnsureBuilt(version, foreignFixtureGOOS, foreignFixtureGOARCH); err != nil || got != owner.path {
		t.Fatalf("later reader did not use the published entry: path=%q err=%v", got, err)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("extraction ran %d times, want 1", n)
	}
}

func TestEnsureBuiltSuccessorSurvivesCrashedOwnerAndLateOrphanWrite(t *testing.T) {
	fixture := foreignAgentFixture(t)
	newBundleTestEnv(t)
	shortenBuildLockWait(t, 30*time.Second)
	const version = "crashed-writer"
	path := CachePath(version, foreignFixtureGOOS, foreignFixtureGOARCH)
	fixturePath := filepath.Join(t.TempDir(), "fixture")
	if err := os.WriteFile(fixturePath, fixture, 0o755); err != nil {
		t.Fatal(err)
	}

	crashed := startTestHelperProcess(t, "stall-extract",
		"WEFT_AGENTDEPLOY_FIXTURE="+fixturePath, "WEFT_AGENTDEPLOY_VERSION="+version)
	orphanTarget := crashed.await(t, "staged ")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("crashed owner's partial bytes are visible (stat error %v)", err)
	}
	heldInode, err := os.Stat(path + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	crashed.kill()

	restore := SetExtractFunc(func(_, _, _, outputPath string) error {
		if filepath.Dir(outputPath) == filepath.Dir(orphanTarget) {
			return errors.New("successor reused the dead owner's staging directory")
		}
		return os.WriteFile(outputPath, fixture, 0o755)
	})
	defer restore()
	got, err := EnsureBuilt(version, foreignFixtureGOOS, foreignFixtureGOARCH)
	if err != nil {
		t.Fatalf("successor after owner crash: %v", err)
	}

	// A builder child orphaned by the crash finishes writing into its owner's
	// staging path after the successor published.
	if err := os.WriteFile(orphanTarget, []byte("late orphan bytes"), 0o755); err != nil {
		t.Fatalf("dead owner's staging path was removed by the successor: %v", err)
	}
	published, err := os.ReadFile(got)
	if err != nil || !bytes.Equal(published, fixture) {
		t.Fatalf("late orphan write changed the published agent (read error %v)", err)
	}
	finalInfo, err := os.Stat(got)
	if err != nil {
		t.Fatal(err)
	}
	orphanInfo, err := os.Stat(orphanTarget)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(finalInfo, orphanInfo) {
		t.Fatal("published entry shares an inode with the dead owner's staging file")
	}
	currentInode, err := os.Stat(path + ".lock")
	if err != nil || !os.SameFile(heldInode, currentInode) {
		t.Fatalf("lock inode changed across owner crash (stat error %v)", err)
	}
}

func TestEnsureBuiltFailedWriterPublishesNothingAndLeavesSuccessorOutput(t *testing.T) {
	fixture := foreignAgentFixture(t)
	newBundleTestEnv(t)
	for i, tc := range []struct {
		name         string
		fail         func() error
		notAvailable bool
	}{
		// Truncated bytes behind a success report are rejected by verification
		// and remain an unavailable-agent result for deploy's host fallback.
		{name: "truncated bytes reported as success", fail: func() error { return nil }, notAvailable: true},
		{name: "writer error after partial bytes", fail: func() error { return errors.New("simulated write failure") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			version := "failed-writer-" + strconv.Itoa(i)
			path := CachePath(version, foreignFixtureGOOS, foreignFixtureGOARCH)

			var calls atomic.Int32
			failedStaging := make(chan string, 1)
			releaseFailure := make(chan struct{})
			restore := SetExtractFunc(func(_, _, _, outputPath string) error {
				if calls.Add(1) == 1 {
					if err := os.WriteFile(outputPath, fixture[:len(fixture)/2], 0o755); err != nil {
						return err
					}
					failedStaging <- outputPath
					<-releaseFailure
					return tc.fail()
				}
				return os.WriteFile(outputPath, fixture, 0o755)
			})
			defer restore()

			type result struct {
				path string
				err  error
			}
			failedDone := make(chan result, 1)
			go func() {
				got, err := EnsureBuilt(version, foreignFixtureGOOS, foreignFixtureGOARCH)
				failedDone <- result{got, err}
			}()
			staged := <-failedStaging
			successorDone := make(chan result, 1)
			go func() {
				got, err := EnsureBuilt(version, foreignFixtureGOOS, foreignFixtureGOARCH)
				successorDone <- result{got, err}
			}()
			close(releaseFailure)

			failed := <-failedDone
			if failed.err == nil {
				t.Fatalf("failed writer reported success with %s", failed.path)
			}
			if tc.notAvailable && !errors.Is(failed.err, ErrAgentNotAvailable) {
				t.Fatalf("rejected bundled bytes lost ErrAgentNotAvailable: %v", failed.err)
			}
			successor := <-successorDone
			if successor.err != nil {
				t.Fatalf("successor after failed writer: %v", successor.err)
			}
			published, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(published, fixture) {
				t.Fatalf("successor's verified bytes are not the published entry (read error %v)", err)
			}
			if _, err := os.Stat(filepath.Dir(staged)); !os.IsNotExist(err) {
				t.Fatalf("failed writer left its partial staging behind (stat error %v)", err)
			}
		})
	}
}

func TestEnsureBuiltLeavesLegacyCacheStateUntouched(t *testing.T) {
	fixture := foreignAgentFixture(t)
	newBundleTestEnv(t)
	shortenBuildLockWait(t, 200*time.Millisecond)
	cacheRoot, err := os.UserCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	// The previous client layout, populated as a live or unknown legacy owner
	// would leave it: an O_EXCL PID lock, its fixed temp file and a final entry.
	legacyRoot := filepath.Join(cacheRoot, "weft", "builds")
	for _, tc := range []struct{ version, lockContents string }{
		{"legacy-live-owner", strconv.Itoa(os.Getpid())},
		{"legacy-unknown-owner", "not-a-pid"},
	} {
		dir := filepath.Join(legacyRoot, tc.version, foreignFixtureGOOS+"-"+foreignFixtureGOARCH)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		for name, contents := range map[string]string{
			"weft-agent.lock": tc.lockContents,
			"weft-agent.tmp":  "legacy partial bytes",
			"weft-agent":      "legacy bytes",
		} {
			path := filepath.Join(dir, name)
			if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
				t.Fatal(err)
			}
			old := time.Now().Add(-time.Hour)
			if err := os.Chtimes(path, old, old); err != nil {
				t.Fatal(err)
			}
		}
	}
	before := snapshotTree(t, legacyRoot)

	restore := SetExtractFunc(func(_, _, _, outputPath string) error {
		return os.WriteFile(outputPath, fixture, 0o755)
	})
	defer restore()
	for _, version := range []string{"legacy-live-owner", "legacy-unknown-owner"} {
		got, err := EnsureBuilt(version, foreignFixtureGOOS, foreignFixtureGOARCH)
		if err != nil {
			t.Fatalf("EnsureBuilt beside legacy %s state: %v", version, err)
		}
		if published, err := os.ReadFile(got); err != nil || !bytes.Equal(published, fixture) {
			t.Fatalf("EnsureBuilt for %s returned legacy or unverified bytes (read error %v)", version, err)
		}
	}
	assertTreeUnchanged(t, before, snapshotTree(t, legacyRoot))
}

type treeEntry struct {
	info os.FileInfo
	data []byte
}

func snapshotTree(t *testing.T, root string) map[string]treeEntry {
	t.Helper()
	entries := map[string]treeEntry{}
	err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		entry := treeEntry{info: info}
		if info.Mode().IsRegular() {
			if entry.data, err = os.ReadFile(path); err != nil {
				return err
			}
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		entries[rel] = entry
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return entries
}

func assertTreeUnchanged(t *testing.T, before, after map[string]treeEntry) {
	t.Helper()
	for name := range after {
		if _, ok := before[name]; !ok {
			t.Errorf("legacy tree gained %s", name)
		}
	}
	for name, was := range before {
		now, ok := after[name]
		switch {
		case !ok:
			t.Errorf("legacy %s was removed", name)
		case !os.SameFile(was.info, now.info):
			t.Errorf("legacy %s was replaced by another inode", name)
		case was.info.Mode() != now.info.Mode() || was.info.Size() != now.info.Size() || !was.info.ModTime().Equal(now.info.ModTime()):
			t.Errorf("legacy %s metadata changed", name)
		case !bytes.Equal(was.data, now.data):
			t.Errorf("legacy %s bytes changed", name)
		}
	}
}
