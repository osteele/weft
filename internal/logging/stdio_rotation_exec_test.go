package logging

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestRotationRetainedDescriptorsDoNotLeakThroughExec(t *testing.T) {
	path := os.Getenv("WEFT_ROTATION_EXEC_PATH")
	switch os.Getenv("WEFT_ROTATION_EXEC_MODE") {
	case "probe":
		fd, err := strconv.Atoi(os.Getenv("WEFT_ROTATION_EXEC_FD"))
		if err != nil {
			t.Fatal(err)
		}
		var inherited, current unix.Stat_t
		if err := unix.Fstat(fd, &inherited); err == unix.EBADF {
			return
		} else if err != nil {
			t.Fatal(err)
		}
		if err := unix.Stat(path, &current); err != nil {
			t.Fatal(err)
		}
		if inherited.Dev == current.Dev && inherited.Ino == current.Ino {
			t.Fatalf("exec child inherited retained log descriptor %d", fd)
		}
		return
	case "owner":
		controller, err := StartDaemonStdioRotationWithOptions(path, "", RotationOptions{MaxBytes: 1, Archives: 1, Interval: time.Hour}, func(err error) { t.Error(err) })
		if err != nil {
			t.Fatal(err)
		}
		defer controller.Stop()
		for generation := 0; generation < 2; generation++ {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRotationRetainedDescriptorsDoNotLeakThroughExec$")
			command.Env = append(os.Environ(), "WEFT_ROTATION_EXEC_MODE=probe", "WEFT_ROTATION_EXEC_FD="+strconv.Itoa(controller.sinks[0].fd))
			output, runErr := command.CombinedOutput()
			cancel()
			if runErr != nil {
				t.Fatalf("generation %d: %v: %s", generation, runErr, output)
			}
			if generation == 0 {
				if _, err := unix.Write(1, []byte("rotate-before-second-exec\n")); err != nil {
					t.Fatal(err)
				}
				if err := controller.rotateDue(); err != nil {
					t.Fatal(err)
				}
			}
		}
		return
	}
	path = filepath.Join(t.TempDir(), "daemon.log")
	out, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRotationRetainedDescriptorsDoNotLeakThroughExec$")
	command.Env = append(os.Environ(), "WEFT_ROTATION_EXEC_MODE=owner", "WEFT_ROTATION_EXEC_PATH="+path)
	command.Stdout, command.Stderr = out, out
	if err := command.Run(); err != nil {
		body, readErr := os.ReadFile(path)
		t.Fatalf("isolated rotation owner: %v; log=%q readErr=%v", err, body, readErr)
	}
}
