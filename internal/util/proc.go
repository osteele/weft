package util

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

// IsProcessAlive reports whether a process with the given PID is reachable.
// Uses signal 0, which doesn't deliver but tells us whether the process
// exists and is signalable from this process. Zombie processes are treated as
// not alive: they still have a process table entry, but cannot make progress or
// release resources they owned before exit.
func IsProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	err = proc.Signal(syscall.Signal(0))
	if err != nil && !errors.Is(err, syscall.EPERM) {
		return false
	}
	return !processIsZombie(pid)
}

func processIsZombie(pid int) bool {
	out, err := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return false
	}
	return strings.HasPrefix(strings.TrimSpace(string(out)), "Z")
}

// ProcessExecutable returns the absolute path of the program pid is running.
// On Linux it reads /proc/<pid>/exe, which is the full resolved path; ps comm
// there is only the program name cut to 15 characters, so it is not used. On
// other systems it takes the path ps reports, and anything that is not an
// absolute path is treated as unknown. ok is false when the path cannot be
// determined, which is not evidence the process is gone.
func ProcessExecutable(pid int) (path string, ok bool) {
	if runtime.GOOS == "linux" {
		target, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
		if err != nil {
			return "", false
		}
		return strings.TrimSuffix(target, " (deleted)"), true
	}
	out, err := exec.Command("ps", "-o", "comm=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return "", false
	}
	command := strings.TrimSpace(string(out))
	if !filepath.IsAbs(command) {
		return "", false
	}
	return command, true
}
