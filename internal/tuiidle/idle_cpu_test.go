// Package tuiidle holds the idle-CPU check for the read-only dashboard. It
// needs a built weft binary and a minute of wall time, so it runs only from
// `just check-tui-idle`, which supplies WEFT_TUI_IDLE_BINARY.
package tuiidle

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/creack/pty"
	"github.com/osteele/weft/internal/db"
)

// idleCPUCap is the requirement: a read-only dashboard whose scope does not
// change, receiving no input, uses at most 1% of one core. One such
// dashboard stays open per agent session for the session's whole life, so
// its idle cost is multiplied by the number of sessions.
const idleCPUCap = 0.01

const (
	warmup        = 15 * time.Second
	measureWindow = 60 * time.Second
	writeInterval = 500 * time.Millisecond
)

// lockedBuffer collects the dashboard's terminal output.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) Contains(s string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Contains(b.buf.Bytes(), []byte(s))
}

func (b *lockedBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

// processCPU reports a process's own user+system CPU time, as ps does.
func processCPU(t *testing.T, pid int) time.Duration {
	t.Helper()
	out, err := exec.Command("ps", "-o", "time=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		t.Fatalf("ps %d: %v", pid, err)
	}
	field := strings.TrimSpace(string(out))
	minutes, seconds, ok := strings.Cut(field, ":")
	if !ok {
		t.Fatalf("unparseable ps time %q", field)
	}
	m, err := strconv.Atoi(minutes)
	if err != nil {
		t.Fatalf("unparseable ps minutes %q", field)
	}
	s, err := strconv.ParseFloat(seconds, 64)
	if err != nil {
		t.Fatalf("unparseable ps seconds %q", field)
	}
	return time.Duration(m)*time.Minute + time.Duration(s*float64(time.Second))
}

func recordJob(t *testing.T, database *sql.DB, session, root, name string) int64 {
	t.Helper()
	jobID, err := db.RecordQueued(database, "studio", root, "echo "+name, name)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobSubmitterSession(database, jobID, session); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET project_root = ? WHERE id = ?`, root, jobID); err != nil {
		t.Fatal(err)
	}
	return jobID
}

// TestReadOnlyDashboardIdleCPU runs a read-only dashboard in an isolated weft
// home while another process writes to jobs outside its scope twice a
// second, and holds its CPU to idleCPUCap. The dashboard starts the daemon
// itself, as it would on a machine where none is running.
func TestReadOnlyDashboardIdleCPU(t *testing.T) {
	binary := os.Getenv("WEFT_TUI_IDLE_BINARY")
	if binary == "" {
		t.Skip("run through `just check-tui-idle`")
	}

	// A short root keeps the daemon socket path under the Unix-socket limit.
	root, err := os.MkdirTemp("/tmp", "wti-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "project")
	for _, dir := range []string{home, project} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	env := append(os.Environ(),
		"HOME="+home,
		"XDG_STATE_HOME="+filepath.Join(root, "state"),
		"XDG_CONFIG_HOME="+filepath.Join(root, "config"),
		"XDG_DATA_HOME="+filepath.Join(root, "data"),
		"XDG_CACHE_HOME="+filepath.Join(root, "cache"),
		"TERM=xterm-256color",
	)
	// WEFT_TUI_IDLE_PROFILE names a file to receive a CPU profile of the
	// measured window, for finding what a failing run spends its time on.
	profilePath := os.Getenv("WEFT_TUI_IDLE_PROFILE")
	if profilePath == "" {
		env = append(env, "WEFT_PPROF=0")
	}

	stateDir := filepath.Join(root, "state", "weft")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	restore := db.SetDBPath(filepath.Join(stateDir, "jobs.db"))
	t.Cleanup(restore)
	database, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	const session = "idle-check-session"
	inScope := recordJob(t, database, session, project, "watched")
	outOfScope := recordJob(t, database, "another-session", project, "unrelated")

	cmd := exec.Command(binary, "tui", "--session", session, "--project", project, "--read-only")
	cmd.Env = env
	cmd.Dir = project
	tty, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: 50, Cols: 160})
	if err != nil {
		t.Fatalf("start dashboard: %v", err)
	}
	daemonPIDFile := filepath.Join(home, ".cache", "weft", "daemon.pid")
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
		_ = tty.Close()
		if data, err := os.ReadFile(daemonPIDFile); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil {
				_ = syscall.Kill(pid, syscall.SIGTERM)
			}
		}
	})
	output := &lockedBuffer{}
	go func() {
		buf := make([]byte, 64*1024)
		for {
			n, err := tty.Read(buf)
			if n > 0 {
				_, _ = output.Write(buf[:n])
			}
			if err != nil {
				return
			}
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	writes := 0
	var writesMu sync.Mutex
	go func() {
		ticker := time.NewTicker(writeInterval)
		defer ticker.Stop()
		for i := 0; ; i++ {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, err := database.Exec(`UPDATE jobs SET description = ? WHERE id = ?`, fmt.Sprintf("unrelated %d", i), outOfScope); err == nil {
					writesMu.Lock()
					writes++
					writesMu.Unlock()
				}
			}
		}
	}()

	time.Sleep(warmup)
	if _, err := os.Stat(daemonPIDFile); err != nil {
		t.Fatalf("the dashboard did not start the daemon: %v", err)
	}
	output.Reset()
	profileDone := make(chan error, 1)
	if profilePath != "" {
		go func() {
			profileDone <- captureProfile(filepath.Join(home, ".cache", "weft", "pprof"), cmd.Process.Pid, profilePath)
		}()
	}
	start := processCPU(t, cmd.Process.Pid)
	began := time.Now()
	time.Sleep(measureWindow)
	used := processCPU(t, cmd.Process.Pid) - start
	elapsed := time.Since(began)
	fraction := used.Seconds() / elapsed.Seconds()
	writesMu.Lock()
	t.Logf("dashboard CPU %v over %v = %.2f%% of a core, during %d unrelated writes", used, elapsed.Round(time.Second), 100*fraction, writes)
	writesMu.Unlock()

	if profilePath != "" {
		if err := <-profileDone; err != nil {
			t.Errorf("capture profile: %v", err)
		} else {
			t.Logf("CPU profile of the measured window: %s", profilePath)
		}
	}

	// The measurement must be of the daemon-fed mode, not the fallback.
	if output.Contains("live updates unavailable") {
		t.Fatal("the dashboard lost its daemon feed during the measurement")
	}
	if fraction > idleCPUCap {
		t.Errorf("idle read-only dashboard used %.2f%% of a core, cap %.0f%%", 100*fraction, 100*idleCPUCap)
	}

	// The feed must still deliver changes to the dashboard's own scope.
	const marker = "SCOPE-CHANGE-MARKER"
	if _, err := database.Exec(`UPDATE jobs SET description = ? WHERE id = ?`, marker, inScope); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for !output.Contains(marker) {
		if time.Now().After(deadline) {
			t.Fatal("a change to the dashboard's own job did not reach the screen within 10s")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// captureProfile fetches a CPU profile covering the measured window from the
// dashboard's pprof listener, whose address weft records per PID.
func captureProfile(pprofDir string, pid int, dest string) error {
	addr, err := os.ReadFile(filepath.Join(pprofDir, fmt.Sprintf("%d.addr", pid)))
	if err != nil {
		return err
	}
	url := fmt.Sprintf("http://%s/debug/pprof/profile?seconds=%d", strings.TrimSpace(string(addr)), int(measureWindow.Seconds()))
	return exec.Command("curl", "-sf", "-o", dest, url).Run()
}
