package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/agentenv"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestOpsLogInitialization(t *testing.T) {
	tmpDir := t.TempDir()
	logPath := filepath.Join(tmpDir, "test-agent-ops.log")

	if err := oplog.Init(logPath, 0); err != nil {
		t.Fatalf("oplog.Init: %v", err)
	}

	oplog.Log(oplog.OpAgentStart, oplog.WithDetail("test-version"))
	oplog.Log(oplog.OpAgentStop, oplog.WithDetail("signal: SIGTERM"))
	oplog.Close()

	entries, err := oplog.ReadEntries(logPath)
	if err != nil {
		t.Fatalf("read entries: %v", err)
	}

	if len(entries) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(entries))
	}
	if entries[0].Operation != oplog.OpAgentStart {
		t.Errorf("entry 0: expected op %q, got %q", oplog.OpAgentStart, entries[0].Operation)
	}
	if entries[0].Detail != "test-version" {
		t.Errorf("entry 0: expected detail 'test-version', got %q", entries[0].Detail)
	}
	if entries[1].Operation != oplog.OpAgentStop {
		t.Errorf("entry 1: expected op %q, got %q", oplog.OpAgentStop, entries[1].Operation)
	}
}

func TestAgentOpConstants(t *testing.T) {
	ops := []string{
		oplog.OpAgentStart,
		oplog.OpAgentStop,
		oplog.OpAgentVersion,
	}
	for _, op := range ops {
		if !strings.HasPrefix(op, "agent.") {
			t.Errorf("agent op %q should have 'agent.' prefix", op)
		}
	}
}

func TestEnsureUserToolPath(t *testing.T) {
	t.Setenv("HOME", "/Users/agent")
	t.Setenv("PATH", "/usr/bin:/bin")

	agentenv.EnsureToolPath()

	got := os.Getenv("PATH")
	wantPrefix := "/Users/agent/.local/share/mise/installs/python/latest/bin:/Users/agent/.local/share/mise/shims:/Users/agent/.cache/weft/bin:/Users/agent/.local/bin:/Users/agent/bin:/opt/homebrew/bin:/opt/homebrew/sbin:/usr/local/bin:/usr/local/sbin:/usr/bin:/bin"
	if got != wantPrefix {
		t.Fatalf("PATH = %q, want %q", got, wantPrefix)
	}
}

func TestParseRunQueueArgs(t *testing.T) {
	t.Run("accepts no queue name", func(t *testing.T) {
		args, err := parseRunQueueArgs(nil)
		if err != nil {
			t.Fatalf("parseRunQueueArgs() error = %v", err)
		}
		if args.R2Bucket != "" {
			t.Fatalf("parseRunQueueArgs() r2Bucket = %q, want empty", args.R2Bucket)
		}
	})

	t.Run("accepts explicit default queue for compatibility", func(t *testing.T) {
		args, err := parseRunQueueArgs([]string{"default", "--r2-bucket=test-bucket", "--r2-queue-host=studio"})
		if err != nil {
			t.Fatalf("parseRunQueueArgs() error = %v", err)
		}
		if args.R2Bucket != "test-bucket" {
			t.Fatalf("parseRunQueueArgs() r2Bucket = %q, want test-bucket", args.R2Bucket)
		}
		if args.R2QueueHost != "studio" {
			t.Fatalf("parseRunQueueArgs() r2QueueHost = %q, want studio", args.R2QueueHost)
		}
	})

	t.Run("rejects non-default queue", func(t *testing.T) {
		if _, err := parseRunQueueArgs([]string{"gpu"}); err == nil {
			t.Fatal("parseRunQueueArgs() error = nil, want error")
		}
	})
}

func TestRunQueueGracefulStopExitsSuccessfully(t *testing.T) {
	const helperEnv = "WEFT_TEST_RUN_QUEUE_STOP_HELPER"
	if os.Getenv(helperEnv) == "1" {
		home := t.TempDir()
		t.Setenv("HOME", home)
		queueDir := filepath.Join(home, ".cache", "weft", "queue")
		if err := os.MkdirAll(queueDir, 0755); err != nil {
			t.Fatal(err)
		}
		command, err := json.Marshal(opsqueue.NewStopCommand())
		if err != nil {
			t.Fatal(err)
		}
		command = append(command, '\n')
		if err := os.WriteFile(filepath.Join(queueDir, opsqueue.CommandsFileName()), command, 0600); err != nil {
			t.Fatal(err)
		}
		if code := runAgentSubcommand("run-queue", nil); code != 0 {
			t.Fatalf("run-queue graceful stop code = %d, want 0", code)
		}
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestRunQueueGracefulStopExitsSuccessfully$")
	cmd.Env = append(os.Environ(), helperEnv+"=1")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("graceful stop process failed: %v\n%s", err, output)
	}
}

func TestRunQueueWaiterSIGTERMExitsSuccessfullyWithoutLock(t *testing.T) {
	const helperEnv = "WEFT_TEST_RUN_QUEUE_WAITER_HELPER"
	const homeEnv = "WEFT_TEST_RUN_QUEUE_HOME"
	if os.Getenv(helperEnv) == "1" {
		t.Setenv("HOME", os.Getenv(homeEnv))
		os.Exit(runAgentSubcommand("run-queue", nil))
	}
	// Pass the same temporary home explicitly because TestMain resets HOME in
	// every subprocess, including this helper.
	home := t.TempDir()
	queueDir := filepath.Join(home, ".cache", "weft", "queue")
	if err := os.MkdirAll(queueDir, 0755); err != nil {
		t.Fatal(err)
	}
	lockPath := filepath.Join(queueDir, "runner.lock")
	fd, err := syscall.Open(lockPath, syscall.O_CREAT|syscall.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestRunQueueWaiterSIGTERMExitsSuccessfullyWithoutLock$")
	cmd.Env = append(os.Environ(), helperEnv+"=1", homeEnv+"="+home)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		t.Fatalf("runner exited before SIGTERM while lock was held: %v", err)
	case <-time.After(250 * time.Millisecond):
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("waiting runner exit = %v, want success", err)
		}
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("waiting runner did not exit after SIGTERM")
	}
	if err := syscall.Flock(fd, syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	probeFD, err := syscall.Open(lockPath, syscall.O_CREAT|syscall.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(probeFD)
	if err := syscall.Flock(probeFD, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("queue lock remained unavailable after waiter exit: %v", err)
	}
}
