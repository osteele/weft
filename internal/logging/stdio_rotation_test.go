package logging

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

const rotationChildEnv = "WEFT_STDIO_ROTATION_CHILD"

func TestDaemonRotationSubprocess(t *testing.T) {
	if os.Getenv(rotationChildEnv) != "" {
		return
	}
	dir := t.TempDir()
	outPath, err := filepath.Abs(filepath.Join(dir, "stdout.log"))
	if err != nil {
		t.Fatal(err)
	}
	errPath, err := filepath.Abs(filepath.Join(dir, "stderr.log"))
	if err != nil {
		t.Fatal(err)
	}
	var runErr error
	for lifetime := 0; lifetime < 2; lifetime++ {
		// Each child must inherit descriptors for the current pathname, not the
		// prior generation's now-archived inode.
		out, err := os.OpenFile(outPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
		if err != nil {
			t.Fatal(err)
		}
		errFile, err := os.OpenFile(errPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
		if err != nil {
			out.Close()
			t.Fatal(err)
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestRotationChild$")
		cmd.Env = append(os.Environ(), rotationChildEnv+"=1", "WEFT_ROTATION_OUT="+outPath, "WEFT_ROTATION_ERR="+errPath)
		cmd.Stdout, cmd.Stderr = out, errFile
		runErr = cmd.Run()
		_ = out.Close()
		_ = errFile.Close()
		if runErr == nil {
			t.Fatalf("panic child lifetime %d unexpectedly succeeded", lifetime)
		}
	}
	archives, err := filepath.Glob(outPath + ".weft-archive.1")
	if err != nil {
		t.Fatal(err)
	}
	if len(archives) != 1 {
		t.Fatalf("want one retained stdout archive, got %v", archives)
	}
	old, err := os.ReadFile(archives[0])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(old), "after-fd1") {
		t.Fatalf("latest retained archive lacks first-generation writes: %q", old)
	}
	current, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(current), "final-fd1") {
		t.Fatalf("post-second-rotation direct fd1 write absent: %q", current)
	}
	stderr, err := os.ReadFile(errPath)
	if err != nil {
		t.Fatal(err)
	}
	errArchives, err := filepath.Glob(errPath + ".weft-archive.1")
	if err != nil {
		t.Fatal(err)
	}
	if len(errArchives) != 1 {
		t.Fatalf("want one retained stderr archive, got %v", errArchives)
	}
	stderrOld, err := os.ReadFile(errArchives[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"after-fd2", "fmt-after", "slog-after"} {
		if !strings.Contains(string(stderrOld), want) {
			t.Errorf("retained stderr archive lacks %q: %q", want, stderrOld)
		}
	}
	if !strings.Contains(string(stderr), "rotation-child-panic") {
		t.Errorf("active stderr lacks panic bytes: %q", stderr)
	}
}

// This test is invoked only as a bounded child with file-backed stdout/stderr.
func TestRotationChild(t *testing.T) {
	if os.Getenv(rotationChildEnv) == "" {
		return
	}
	outPath, errPath := os.Getenv("WEFT_ROTATION_OUT"), os.Getenv("WEFT_ROTATION_ERR")
	c, err := StartDaemonStdioRotationWithOptions(outPath, errPath, RotationOptions{MaxBytes: 5, Archives: 1, Interval: time.Hour}, func(err error) { fmt.Fprintf(os.Stderr, "rotation failure: %v\n", err) })
	if err != nil {
		panic(err)
	}
	defer c.Stop()
	_, _ = syscall.Write(1, []byte("before\n"))
	_, _ = syscall.Write(2, []byte("before-fd2\n"))
	if err := c.rotateDue(); err != nil {
		panic(err)
	}
	_, _ = syscall.Write(1, []byte("after-fd1\n"))
	_, _ = syscall.Write(2, []byte("after-fd2\n"))
	fmt.Fprintln(os.Stderr, "fmt-after")
	slog.New(slog.NewTextHandler(os.Stderr, nil)).Info("slog-after")
	if err := c.rotateDue(); err != nil {
		panic(err)
	}
	_, _ = syscall.Write(1, []byte("final-fd1\n"))
	panic("rotation-child-panic")
}

func TestRotationRefusesArchiveWithoutSidecar(t *testing.T) {
	if os.Getenv(rotationChildEnv) == "missing-owner" {
		path := os.Getenv("WEFT_ROTATION_OUT")
		c, err := StartDaemonStdioRotationWithOptions(path, "", RotationOptions{MaxBytes: 1, Archives: 1, Interval: time.Hour}, func(error) {})
		if err != nil {
			panic(err)
		}
		defer c.Stop()
		_, _ = syscall.Write(1, []byte("trigger"))
		if err := c.rotateDue(); err == nil {
			panic("rotation accepted archive without ownership sidecar")
		}
		return
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "stdout.log")
	if err := os.WriteFile(path, []byte("current"), 0o640); err != nil {
		t.Fatal(err)
	}
	archive := archivePath(path, 1)
	if err := os.WriteFile(archive, []byte("unowned history"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestRotationRefusesArchiveWithoutSidecar$")
	cmd.Env = append(os.Environ(), rotationChildEnv+"=missing-owner", "WEFT_ROTATION_OUT="+path)
	out, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout = out
	runErr := cmd.Run()
	_ = out.Close()
	if runErr != nil {
		t.Fatalf("isolated rotation child: %v", runErr)
	}
	got, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "unowned history" {
		t.Fatalf("unowned archive changed: %q", got)
	}
	if _, err := os.Lstat(archiveOwner(path, 1)); !os.IsNotExist(err) {
		t.Fatalf("unexpected ownership record: %v", err)
	}
}

func TestRotationLeavesUnownedPipeAlone(t *testing.T) {
	if os.Getenv(rotationChildEnv) != "" {
		return
	}
	// The test process itself is never redirected: the child inherits a pipe,
	// and the expected file belongs to a private fixture directory.
	dir := t.TempDir()
	expected := filepath.Join(dir, "not-the-pipe.log")
	f, err := os.Create(expected)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestRotationPipeChild$")
	cmd.Env = append(os.Environ(), rotationChildEnv+"=pipe", "WEFT_ROTATION_EXPECTED="+expected)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("pipe child: %v: %s", err, output)
	}
}
func TestRotationPipeChild(t *testing.T) {
	if os.Getenv(rotationChildEnv) != "pipe" {
		return
	}
	var before syscall.Stat_t
	if err := syscall.Fstat(1, &before); err != nil {
		t.Fatal(err)
	}
	c, err := StartDaemonStdioRotationWithOptions(os.Getenv("WEFT_ROTATION_EXPECTED"), "", RotationOptions{MaxBytes: 1, Archives: 1, Interval: time.Hour}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	if len(c.sinks) != 0 {
		t.Fatal("pipe binding was claimed")
	}
	var after syscall.Stat_t
	if err := syscall.Fstat(1, &after); err != nil {
		t.Fatal(err)
	}
	if before.Dev != after.Dev || before.Ino != after.Ino || before.Mode != after.Mode {
		t.Fatal("stdout binding changed")
	}
}

func TestRotationRetainsNewestArchives(t *testing.T) {
	if os.Getenv(rotationChildEnv) == "retention" {
		path := os.Getenv("WEFT_ROTATION_OUT")
		controller, err := StartDaemonStdioRotationWithOptions(path, "", RotationOptions{MaxBytes: 1, Archives: 3, Interval: time.Hour}, func(err error) { panic(err) })
		if err != nil {
			t.Fatal(err)
		}
		defer controller.Stop()
		for generation := 1; generation <= 5; generation++ {
			fmt.Fprintf(os.Stdout, "generation-%d\n", generation)
			if err := controller.rotateDue(); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
	path := filepath.Join(t.TempDir(), "stdout.log")
	out, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestRotationRetainsNewestArchives$")
	command.Env = append(os.Environ(), rotationChildEnv+"=retention", "WEFT_ROTATION_OUT="+path)
	command.Stdout, command.Stderr = out, os.Stderr
	runErr := command.Run()
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	if runErr != nil {
		t.Fatalf("rotation child: %v", runErr)
	}
	for slot := 1; slot <= 3; slot++ {
		body, err := os.ReadFile(archivePath(path, slot))
		if err != nil {
			t.Fatal(err)
		}
		if want := fmt.Sprintf("generation-%d\n", 6-slot); string(body) != want {
			t.Errorf("archive %d: got %q, want %q", slot, body, want)
		}
		if _, err := verifyArchive(path, slot); err != nil {
			t.Errorf("archive %d lost ownership: %v", slot, err)
		}
	}
}

func TestRotationStopsObserverAfterOwnershipFailure(t *testing.T) {
	failures := 0
	controller := &StdioRotation{
		options: RotationOptions{Interval: time.Millisecond},
		sinks:   []*rotationSink{{fd: -1}},
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
		failure: func(error) { failures++ },
	}
	go controller.loop()
	defer controller.Stop()
	select {
	case <-controller.done:
		if failures != 1 {
			t.Fatalf("ownership failure emitted %d diagnostics, want one", failures)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("rotation observer kept running after sticky ownership failure")
	}
}

func TestRotationRecoversOrphanedArchiveOwner(t *testing.T) {
	if os.Getenv(rotationChildEnv) == "orphan-owner" {
		path := os.Getenv("WEFT_ROTATION_OUT")
		controller, err := StartDaemonStdioRotationWithOptions(path, "", RotationOptions{MaxBytes: 1, Archives: 3, Interval: time.Hour}, func(err error) { t.Error(err) })
		if err != nil {
			t.Fatal(err)
		}
		defer controller.Stop()
		fmt.Fprintln(os.Stdout, "removed-generation")
		if err := controller.rotateDue(); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(archivePath(path, 1)); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(os.Stdout, "retained-generation")
		if err := controller.rotateDue(); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(os.Stdout, "continued-output")
		return
	}
	path := filepath.Join(t.TempDir(), "stdout.log")
	out, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestRotationRecoversOrphanedArchiveOwner$")
	command.Env = append(os.Environ(), rotationChildEnv+"=orphan-owner", "WEFT_ROTATION_OUT="+path)
	command.Stdout, command.Stderr = out, os.Stderr
	runErr := command.Run()
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	if runErr != nil {
		t.Fatalf("rotation child: %v", runErr)
	}
	body, err := os.ReadFile(archivePath(path, 1))
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "retained-generation\n" {
		t.Fatalf("recovered archive contains %q", body)
	}
	if _, err := verifyArchive(path, 1); err != nil {
		t.Fatalf("recovered archive lost ownership: %v", err)
	}
	body, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte("continued-output\n")) {
		t.Fatalf("direct writes after recovery contain %q", body)
	}
}
