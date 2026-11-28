package runner

import (
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

func TestCanceledHandoverSuccessorRecoversPhysicalExit(t *testing.T) {
	for _, evidence := range []string{"completion", "status", "no-exit-record"} {
		t.Run(evidence, func(t *testing.T) {
			runnerA, _ := initTestRunner(t)
			runnerA.nowFunc = time.Now
			const jobID, runID = int64(7711), int64(7712)
			id := strconv.FormatInt(jobID, 10)
			paths := NewJobPaths(runnerA.logDir, jobID)
			cmd := exec.Command("sh", "-c", "exit 7")
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			exit := ExtractExitInfo(cmd.Wait())
			if exit.ExitCode != 7 {
				t.Fatalf("native fixture exit = %+v", exit)
			}
			pid := cmd.Process.Pid
			for _, path := range []string{paths.PID, paths.PGID} {
				if err := os.WriteFile(path, []byte(strconv.Itoa(pid)+"\n"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			running := RunningJobState{RunID: runID, StartedAt: time.Now().Add(-time.Second).Unix(), DiskPath: t.TempDir()}
			runnerA.state.AddRunning(id, running)
			switch evidence {
			case "completion":
				if err := WriteCompletionRecord(paths, exit, running, "", "", running.StartedAt, time.Now().Unix(), nil); err != nil {
					t.Fatal(err)
				}
			case "status":
				WriteStatusFile(paths, exit)
			}
			runnerA.cmdProc = NewCommandProcessor(runnerA.commandsFile, runnerA.queueDir, runnerA.logDir)
			appendCmd(t, runnerA.commandsFile, opsqueue.NewCancelAttemptCommand(jobID, runID))
			if _, err := runnerA.cmdProc.ProcessCommands(runnerA.state); err != nil {
				t.Fatal(err)
			}
			runnerA.saveState()

			runnerB := New(Config{QueueDir: runnerA.queueDir, LogDir: runnerA.logDir, WithLimitsEnabled: new(bool)})
			runnerB.nowFunc = time.Now
			var err error
			runnerB.state, err = LoadState(runnerA.stateFile)
			if err != nil {
				t.Fatal(err)
			}
			runnerB.state.SetAgentIdentity("test-agent", opsqueue.QueueProtocolVersion)
			runnerB.cmdProc = NewCommandProcessor(runnerB.commandsFile, runnerB.queueDir, runnerB.logDir)
			finished := make(chan int64, 2)
			runnerB.OnJobFinish = func(_ int64, attempt int64, _ string, _ int) { finished <- attempt }
			appendCmd(t, runnerB.commandsFile, opsqueue.NewHandoverStopCommandForRunnerPID(os.Getpid()))
			if err := runnerB.tick(); err != nil {
				t.Fatal(err)
			}
			if _, occupied := runnerB.state.GetRunning(id); occupied {
				t.Fatal("handover successor retained the physically absent canceled run")
			}
			completion, err := ReadCompletionRecord(paths)
			if err != nil || completion.RunID != runID || completion.ExitCode == 0 {
				t.Fatalf("exact canceled outcome not recovered: %+v, %v", completion, err)
			}
			if evidence != "no-exit-record" && completion.ExitCode != exit.ExitCode {
				t.Fatalf("saved exit changed: got %d want %d", completion.ExitCode, exit.ExitCode)
			}
			select {
			case attempt := <-finished:
				if attempt != runID {
					t.Fatalf("published another attempt: %d", attempt)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("recovered canceled run did not reach its publication hook")
			}
			waitDrainCondition(t, "handover after canceled recovery handoff", func() bool {
				if err := runnerB.tick(); err != nil {
					t.Fatal(err)
				}
				select {
				case <-runnerB.stopCh:
					return true
				default:
					return false
				}
			})
			saved, err := LoadState(runnerB.stateFile)
			if err != nil {
				t.Fatal(err)
			}
			if _, occupied := saved.GetRunning(id); occupied || !saved.AttemptCanceled(jobID, runID) {
				t.Fatal("durable source-stop evidence lost absence or exact cancellation fence")
			}
			runnerB.refreshRunningJobs()
			select {
			case duplicate := <-finished:
				t.Fatalf("recovered publication delivered twice: %d", duplicate)
			default:
			}
		})
	}
}

func TestCanceledRecoveryRetainsLiveOrUnknownGroup(t *testing.T) {
	for _, evidence := range []string{"live", "unknown-identity"} {
		t.Run(evidence, func(t *testing.T) {
			r, _ := initTestRunner(t)
			r.nowFunc = time.Now
			r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
			const jobID, runID = int64(7721), int64(7722)
			id := strconv.FormatInt(jobID, 10)
			paths := NewJobPaths(r.logDir, jobID)
			cmd := exec.Command("sleep", "30")
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			joined := false
			t.Cleanup(func() {
				if !joined {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			})
			pid := cmd.Process.Pid
			for _, path := range []string{paths.PID, paths.PGID} {
				if err := os.WriteFile(path, []byte(strconv.Itoa(pid)+"\n"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if evidence == "unknown-identity" {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				joined = true
				if err := os.WriteFile(paths.PGID, []byte("unreadable-group\n"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			r.state.AddRunning(id, RunningJobState{RunID: runID, StartedAt: time.Now().Add(-time.Second).Unix(), DiskPath: t.TempDir()})
			WriteStatusFile(paths, ExitInfo{ExitCode: 0})
			appendCmd(t, r.commandsFile, opsqueue.NewCancelAttemptCommand(jobID, runID))
			appendCmd(t, r.commandsFile, opsqueue.NewHandoverStopCommandForRunnerPID(os.Getpid()))
			if err := r.tick(); err != nil {
				t.Fatal(err)
			}
			if current, occupied := r.state.GetRunning(id); !occupied || current.RunID != runID {
				t.Fatal("status-only evidence released live or unknown physical work")
			}
			if _, err := ReadCompletionRecord(paths); !os.IsNotExist(err) {
				t.Fatalf("unproven physical exit created completion: %v", err)
			}
			select {
			case <-r.stopCh:
				t.Fatal("handover abandoned canceled work before positive group absence")
			default:
			}
			if evidence == "live" && cmd.Process.Signal(syscall.Signal(0)) != nil {
				t.Fatal("unowned recovery signaled the live fixture")
			}
		})
	}
}
