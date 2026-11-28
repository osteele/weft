package queuerunner

import (
	"errors"
	"fmt"
	"github.com/osteele/weft/internal/ssh"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

func TestRenderLaunchAgent(t *testing.T) {
	plist := string(RenderLaunchAgent("default", "/Users/agent/.cache/weft/queue", "/Users/agent/.cache/weft/queue", "/Users/agent/.cache/weft/bin/weft-agent run-queue --setup-timeout=2m"))
	for _, want := range []string{
		"com.osteele.weft.queue-runner.default", "<key>ProgramArguments</key><array>",
		"<string>/bin/sh</string>", "<string>-lc</string>",
		"<string>/Users/agent/.cache/weft/bin/weft-agent run-queue --setup-timeout=2m</string>",
		"<key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>", "<key>RunAtLoad</key><true/>", "<key>ThrottleInterval</key><integer>30</integer>",
		"<key>HOME</key><string>/Users/agent</string>",
		"<key>StandardOutPath</key><string>/Users/agent/.cache/weft/queue/runner-default.log</string>",
		"<key>StandardErrorPath</key><string>/Users/agent/.cache/weft/queue/runner-default.log</string>",
	} {
		if !strings.Contains(plist, want) {
			t.Errorf("plist missing %q\n%s", want, plist)
		}
	}
	if strings.Contains(plist, "UserName") || strings.Contains(plist, "LimitLoadToSessionType") {
		t.Fatalf("per-user plist contains forbidden identity/session key: %s", plist)
	}
}

func TestCheckLaunchAgentWithFakeRemote(t *testing.T) {
	old := runSupervisorRemote
	t.Cleanup(func() { runSupervisorRemote = old })
	outputs := []string{"Darwin", "agent", "501", "/Users/agent", "LOAD:loaded\nPLIST:current"}
	calls := 0
	runSupervisorRemote = func(host, command string, _ time.Duration) (string, string, error) {
		if host != "fake-host" {
			t.Fatalf("host=%q", host)
		}
		calls++
		if calls == 5 && (!strings.Contains(command, "launchctl print 'gui/501/com.osteele.weft.queue-runner.default'") || !strings.Contains(command, "Library/LaunchAgents")) {
			t.Fatalf("unexpected probe command: %s", command)
		}
		return outputs[calls-1], "", nil
	}
	got, err := CheckLaunchAgent("fake-host", "weft-agent run-queue")
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "loaded-current" || !got.Loaded || got.User != "agent" || got.UID != "501" {
		t.Fatalf("check = %+v", got)
	}
	if got.UserPlist != "/Users/agent/Library/LaunchAgents/com.osteele.weft.queue-runner.default.plist" {
		t.Fatalf("plist path=%q", got.UserPlist)
	}
	if !strings.Contains(got.DesiredPlist, "SuccessfulExit") {
		t.Fatal("desired plist missing")
	}
}

// An unreadable plist leaves the state unknown, but launchctl's positive
// not-loaded answer still rules out a LaunchAgent owning the queue, so tmux
// may start; an unknown load answer may not.
func TestLaunchAgentOwnershipFromProbe(t *testing.T) {
	old := runSupervisorRemote
	t.Cleanup(func() { runSupervisorRemote = old })
	for _, tc := range []struct {
		probe       string
		wantUnknown bool
	}{
		{"LOAD:not-loaded\nPLIST:unknown", false},
		{"LOAD:unknown\nPLIST:unknown", true},
		{"LOAD:domain-unavailable\nPLIST:missing", false},
		// A matching plist must not make an unavailable domain look loaded:
		// kickstart could not start it, leaving the queue with no runner.
		{"LOAD:domain-unavailable\nPLIST:current", false},
	} {
		outputs := []string{"Darwin", "agent", "501", "/Users/agent", tc.probe}
		calls := 0
		runSupervisorRemote = func(_, _ string, _ time.Duration) (string, string, error) {
			calls++
			return outputs[calls-1], "", nil
		}
		got, err := CheckLaunchAgent("fake-host", "weft-agent run-queue")
		if err != nil {
			t.Fatal(err)
		}
		if got.State != "unknown" || got.Loaded {
			t.Fatalf("%q: check = %+v, want unknown and not loaded", tc.probe, got)
		}
		if LaunchAgentOwnershipUnknown(got) != tc.wantUnknown {
			t.Fatalf("%q: ownership unknown = %v, want %v (check %+v)", tc.probe, !tc.wantUnknown, tc.wantUnknown, got)
		}
	}
}

func TestSupervisorProbeCommandClassifiesRemoteExitCodes(t *testing.T) {
	tmp := t.TempDir()
	launchctl := tmp + "/launchctl"
	if err := os.WriteFile(launchctl, []byte("#!/bin/sh\nprintf '%s\\n' \"$FAKE_OUTPUT\" >&2\nexit \"$FAKE_STATUS\"\n"), 0755); err != nil {
		t.Fatal(err)
	}
	user := tmp + "/user.plist"
	if err := os.WriteFile(user, []byte("desired"), 0644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, status, output, load, plist string }{
		{"loaded-current", "0", "", "loaded", "current"},
		{"confirmed-not-loaded", "113", "", "not-loaded", "current"},
		{"service-missing", "1", "Could not find service", "not-loaded", "current"},
		{"domain-unavailable", "1", "Could not find domain for user", "domain-unavailable", "current"},
		{"other-launchctl-error", "1", "permission denied", "unknown", "current"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command("/bin/sh", "-c", SupervisorProbeCommand("label", "501", user, "desired"))
			cmd.Env = append(os.Environ(), "PATH="+tmp+":"+os.Getenv("PATH"), "FAKE_STATUS="+tc.status, "FAKE_OUTPUT="+tc.output)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("probe: %v\n%s", err, out)
			}
			load, plist := ParseSupervisorProbe(string(out))
			if load != tc.load || plist != tc.plist {
				t.Fatalf("probe states=%s/%s want %s/%s output=%q", load, plist, tc.load, tc.plist, out)
			}
		})
	}
}

func TestSupervisorProbeDoesNotWriteLaunchAgentsDirectory(t *testing.T) {
	root := t.TempDir()
	userPlist := root + "/Library/LaunchAgents/runner.plist"
	bin := root + "/bin"
	if err := os.Mkdir(bin, 0755); err != nil {
		t.Fatal(err)
	}
	launchctl := bin + "/launchctl"
	if err := os.WriteFile(launchctl, []byte("#!/bin/sh\necho 'Could not find service' >&2\nexit 113\n"), 0755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("/bin/sh", "-c", SupervisorProbeCommand("label", "501", userPlist, "desired"))
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("probe: %v\n%s", err, out)
	}
	if _, err := os.Stat(root + "/Library/LaunchAgents"); !os.IsNotExist(err) {
		t.Fatalf("probe created LaunchAgents directory: %v", err)
	}
}

func TestEnsureLaunchAgentCreatesFreshLaunchAgentsDirectory(t *testing.T) {
	old := runSupervisorRemote
	t.Cleanup(func() { runSupervisorRemote = old })
	home := t.TempDir()
	bin := home + "/bin"
	if err := os.Mkdir(bin, 0755); err != nil {
		t.Fatal(err)
	}
	marker := home + "/bootstrapped"
	if err := os.WriteFile(bin+"/launchctl", []byte("#!/bin/sh\nprintf '%s\\n' \"$*\" > "+shellQuote(marker)+"\n"), 0755); err != nil {
		t.Fatal(err)
	}
	plist := home + "/Library/LaunchAgents/runner.plist"
	runSupervisorRemote = func(_, command string, _ time.Duration) (string, string, error) {
		cmd := exec.Command("/bin/sh", "-c", command)
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
		output, err := cmd.CombinedOutput()
		if err != nil {
			return string(output), string(output), err
		}
		return string(output), "", nil
	}
	check := SupervisorCheck{Supported: true, UID: "501", User: "agent", UserPlist: plist, DesiredPlist: "fresh plist", State: "not-installed"}
	got, err := EnsureLaunchAgent("fake-host", check)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "loaded-current" {
		t.Fatalf("state=%q", got.State)
	}
	info, err := os.Stat(home + "/Library/LaunchAgents")
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0755 {
		t.Fatalf("LaunchAgents mode=%o, want 755", info.Mode().Perm())
	}
	data, err := os.ReadFile(plist)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != check.DesiredPlist {
		t.Fatalf("plist=%q", data)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("launchctl bootstrap not reached: %v", err)
	}
}

func TestEnsureLaunchAgentFreshAndOutdated(t *testing.T) {
	old := runSupervisorRemote
	t.Cleanup(func() { runSupervisorRemote = old })
	for _, tc := range []struct {
		name   string
		loaded bool
		state  string
	}{
		{"fresh", false, "not-installed"}, {"outdated", true, "loaded-outdated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotCommand string
			runSupervisorRemote = func(_, command string, _ time.Duration) (string, string, error) {
				gotCommand = command
				return "", "", nil
			}
			check := SupervisorCheck{Supported: true, Loaded: tc.loaded, UID: "501", User: "agent", UserPlist: "/Users/agent/Library/LaunchAgents/runner.plist", DesiredPlist: "plist", State: tc.state}
			got, err := EnsureLaunchAgent("fake-host", check)
			if err != nil {
				t.Fatal(err)
			}
			if got.State != "loaded-current" || !got.Loaded {
				t.Fatalf("result=%+v", got)
			}
			if !strings.Contains(gotCommand, "chmod 644") || !strings.Contains(gotCommand, "launchctl bootstrap 'gui/501'") || strings.Contains(gotCommand, "sudo") {
				t.Fatalf("unsafe/incorrect install command: %s", gotCommand)
			}
			if tc.loaded {
				if !strings.Contains(gotCommand, "launchctl bootout 'gui/501/com.osteele.weft.queue-runner.default'") || strings.Index(gotCommand, "bootout") > strings.Index(gotCommand, "bootstrap") {
					t.Fatalf("refresh order incorrect: %s", gotCommand)
				}
			} else if strings.Contains(gotCommand, "bootout") {
				t.Fatalf("fresh install should not bootout: %s", gotCommand)
			}
		})
	}
}

func TestEnsureLaunchAgentReportsMissingGUI(t *testing.T) {
	old := runSupervisorRemote
	t.Cleanup(func() { runSupervisorRemote = old })
	runSupervisorRemote = func(_, _ string, _ time.Duration) (string, string, error) {
		return "", "Bootstrap failed: 125: Domain does not support specified action", errors.New("bootstrap failed")
	}
	got, err := EnsureLaunchAgent("fake-host", SupervisorCheck{Supported: true, UID: "501", User: "agent", UserPlist: "/Users/agent/Library/LaunchAgents/runner.plist", DesiredPlist: "plist", State: "not-installed"})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "needs-gui-session" || got.Loaded {
		t.Fatalf("state=%+v", got)
	}
	if got := SupervisorStatus(got); got != "boot supervisor needs an auto-login GUI session for agent" {
		t.Fatalf("status=%q", got)
	}
}

func TestTmuxHandoverCompletesBeforeLaunchAgentBootstrap(t *testing.T) {
	oldStop, oldRemote := stopQueueRunnersForBootstrapFunc, runSupervisorRemote
	t.Cleanup(func() { stopQueueRunnersForBootstrapFunc, runSupervisorRemote = oldStop, oldRemote })
	active := 1
	var order []string
	stopQueueRunnersForBootstrapFunc = func(_ string, _ SupervisorCheck, tmux bool) error {
		if !tmux {
			t.Fatal("expected legacy tmux runner")
		}
		order = append(order, "stop-and-confirm-tmux")
		active = 0
		return nil
	}
	runSupervisorRemote = func(_, command string, _ time.Duration) (string, string, error) {
		if active != 0 {
			t.Fatal("bootstrap overlapped legacy runner")
		}
		order = append(order, "bootstrap-agent")
		active++
		return "", "", nil
	}
	_, err := BootstrapQueueRunnerSupervisor("fake-host", SupervisorCheck{Supported: true, UID: "501", UserPlist: "/Users/agent/Library/LaunchAgents/runner.plist", DesiredPlist: "plist", State: "not-installed"}, true)
	if err != nil {
		t.Fatal(err)
	}
	if active != 1 || strings.Join(order, ",") != "stop-and-confirm-tmux,bootstrap-agent" {
		t.Fatalf("active=%d order=%v", active, order)
	}
}

// A tmux runner that exits normally removes its own session, so kill-session
// fails during a handover; cleanup must succeed once the session is absent.
func TestKillTmuxSessionAcceptsAlreadyAbsentSession(t *testing.T) {
	old := runTmuxKillRemote
	t.Cleanup(func() { runTmuxKillRemote = old })
	runTmuxKillRemote = func(_, command string, _ time.Duration) (string, string, error) {
		output, err := exec.Command("/bin/sh", "-c", command).CombinedOutput()
		return string(output), "", err
	}
	session := fmt.Sprintf("weft-test-absent-%d-%d", os.Getpid(), time.Now().UnixNano())
	if err := killTmuxSession("fake-host", session); err != nil {
		t.Fatalf("already-absent session: %v", err)
	}

	runTmuxKillRemote = func(string, string, time.Duration) (string, string, error) {
		return "SESSION:present\n", "", nil
	}
	if err := killTmuxSession("fake-host", session); err == nil {
		t.Fatal("a session that survives kill-session must fail cleanup")
	}
	runTmuxKillRemote = func(string, string, time.Duration) (string, string, error) {
		return "", "connection reset", errors.New("exit status 255")
	}
	if err := killTmuxSession("fake-host", session); err == nil {
		t.Fatal("an unreachable host must not count as an absent session")
	}
}

func TestSendStopSignalForLegacyRefusesLaunchAgentOwnedRunner(t *testing.T) {
	oldProbe, oldAppend, oldKill := runLegacyOwnerRemote, appendQueueCommand, killLegacyTmuxSessionFunc
	t.Cleanup(func() {
		runLegacyOwnerRemote, appendQueueCommand, killLegacyTmuxSessionFunc = oldProbe, oldAppend, oldKill
	})
	calls := 0
	runLegacyOwnerRemote = func(string, string, time.Duration) (string, string, error) {
		return "RUNNER:200 PARENT:1 PANE:0", "", nil
	}
	appendQueueCommand = func(string, opsqueue.QueueCommand, opsqueue.AppendCommandOptions) error { calls++; return nil }
	killLegacyTmuxSessionFunc = func(string, string) error { calls++; return nil }
	signaled, err := NewRunner("fake-host").SendStopSignalForLegacy()
	if err != nil {
		t.Fatal(err)
	}
	if signaled || calls != 0 {
		t.Fatalf("signaled=%v calls=%d; launchd-owned process must receive no signal", signaled, calls)
	}
}

func TestSendStopSignalForLegacyTargetsTmuxRunnerPID(t *testing.T) {
	oldProbe, oldAppend, oldKill := runLegacyOwnerRemote, appendQueueCommand, killLegacyTmuxSessionFunc
	t.Cleanup(func() {
		runLegacyOwnerRemote, appendQueueCommand, killLegacyTmuxSessionFunc = oldProbe, oldAppend, oldKill
	})
	runLegacyOwnerRemote = func(string, string, time.Duration) (string, string, error) {
		return "RUNNER:210 PARENT:205 PANE:210", "", nil
	}
	var appended opsqueue.QueueCommand
	appendQueueCommand = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
		appended = command
		return nil
	}
	killLegacyTmuxSessionFunc = func(string, string) error { t.Fatal("must not kill a running legacy runner's session"); return nil }
	signaled, err := NewRunner("fake-host").SendStopSignalForLegacy()
	if err != nil {
		t.Fatal(err)
	}
	if !signaled || appended.Op != opsqueue.OpStop || appended.ExpectedRunnerPID != 210 {
		t.Fatalf("signal=%v command=%+v, want PID-fenced stop for 210", signaled, appended)
	}
}

func TestTmuxWaiterIsRemovedWhenLaunchAgentOwnsRunner(t *testing.T) {
	oldProbe, oldAppend, oldKill := runLegacyOwnerRemote, appendQueueCommand, killLegacyTmuxSessionFunc
	t.Cleanup(func() {
		runLegacyOwnerRemote, appendQueueCommand, killLegacyTmuxSessionFunc = oldProbe, oldAppend, oldKill
	})
	check := SupervisorCheck{Supported: true, Loaded: true, Current: true, ServicePID: 300, State: "loaded-current"}
	// LaunchAgent holds the lock; the tmux process is only a waiter. The migration
	// removes that verified tmux pane, never appending a shared stop command.
	runLegacyOwnerRemote = func(string, string, time.Duration) (string, string, error) {
		return "RUNNER:300 PARENT:501 PANE:302", "", nil
	}
	activeDaemon, activeTmux := 1, 1
	appendQueueCommand = func(string, opsqueue.QueueCommand, opsqueue.AppendCommandOptions) error {
		t.Fatal("must not route a stop through the shared queue")
		return nil
	}
	killLegacyTmuxSessionFunc = func(_ string, session string) error {
		if session != RunnerSessionName() {
			t.Fatalf("session = %q", session)
		}
		activeTmux--
		return nil
	}
	stopped, err := NewRunner("fake-host").SendStopSignalForLegacyWithSupervisor(check)
	if err != nil {
		t.Fatal(err)
	}
	if !stopped || activeDaemon != 1 || activeTmux != 0 {
		t.Fatalf("stopped=%v agent=%d tmux=%d; want exactly one LaunchAgent runner", stopped, activeDaemon, activeTmux)
	}
}

func TestShouldSignalLegacyRunnerRequiresTmuxOrNonLaunchdParent(t *testing.T) {
	for _, tc := range []struct {
		name  string
		owner LegacyRunnerOwner
		want  bool
	}{
		{"tmux pane PID", LegacyRunnerOwner{PID: 7, ParentPID: 1, TmuxPanePID: 7}, true},
		{"non-launchd parent", LegacyRunnerOwner{PID: 7, ParentPID: 6}, true},
		{"launchd owner", LegacyRunnerOwner{PID: 7, ParentPID: 1, TmuxPanePID: 8}, false},
		{"unknown parent", LegacyRunnerOwner{PID: 7}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ShouldSignalLegacyRunner(tc.owner); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestRunnerProcessAliveUsesVerifiedProcessList(t *testing.T) {
	old := listQueueRunnerProcessesFunc
	t.Cleanup(func() { listQueueRunnerProcessesFunc = old })
	for _, tc := range []struct {
		name      string
		processes []QueueRunnerProcess
		want      bool
	}{
		{"alive", []QueueRunnerProcess{{PID: 301, ParentPID: 100}}, true},
		{"missing", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listQueueRunnerProcessesFunc = func(host string) ([]QueueRunnerProcess, error) {
				if host != "fake-host" {
					t.Fatalf("host=%q", host)
				}
				return tc.processes, nil
			}
			got, err := RunnerProcessAlive("fake-host")
			if err != nil || got != tc.want {
				t.Fatalf("got %v, %v want %v, nil", got, err, tc.want)
			}
		})
	}
}

func TestStopQueueProcessesStopsHolderAndWaiters(t *testing.T) {
	oldList, oldSignal, oldWait := listQueueRunnerProcessesFunc, signalQueueRunnerProcessFunc, waitQueueRunnerProcessesFunc
	oldOwner, oldAppend := runLegacyOwnerRemote, appendQueueCommand
	t.Cleanup(func() {
		listQueueRunnerProcessesFunc, signalQueueRunnerProcessFunc, waitQueueRunnerProcessesFunc = oldList, oldSignal, oldWait
		runLegacyOwnerRemote, appendQueueCommand = oldOwner, oldAppend
	})
	check := SupervisorCheck{Supported: true, Loaded: true, Current: true, ServicePID: 301, State: "loaded-current"}
	calls := 0
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) {
		calls++
		if calls == 1 {
			return []QueueRunnerProcess{{PID: 301, ParentPID: 10, Command: "/home/agent/.cache/weft/bin/weft-agent run-queue"}, {PID: 302, ParentPID: 1, Command: "/home/agent/.cache/weft/bin/weft-agent run-queue"}}, nil
		}
		return nil, nil
	}
	runLegacyOwnerRemote = func(string, string, time.Duration) (string, string, error) {
		return "RUNNER:301 PARENT:1 PANE:0", "", nil
	}
	var stop opsqueue.QueueCommand
	appendQueueCommand = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
		stop = command
		return nil
	}
	var signaled []int
	signalQueueRunnerProcessFunc = func(_ string, pid int) error { signaled = append(signaled, pid); return nil }
	var waited []int
	waitQueueRunnerProcessesFunc = func(_ string, pids []int) error { waited = append(waited, pids...); return nil }
	if err := NewRunner("fake-host").StopQueueProcesses(check); err != nil {
		t.Fatal(err)
	}
	if stop.Op != opsqueue.OpStop || stop.ExpectedRunnerPID != 301 {
		t.Fatalf("stop command = %+v", stop)
	}
	if len(signaled) != 1 || signaled[0] != 302 {
		t.Fatalf("signaled waiters = %v, want [302]", signaled)
	}
	if len(waited) != 2 || waited[0] != 301 || waited[1] != 302 {
		t.Fatalf("waited PIDs = %v, want [301 302]", waited)
	}
	if calls != 2 {
		t.Fatalf("process-list calls = %d, want final empty-state verification", calls)
	}
}

func TestStopQueueProcessesUnknownSupervisorStopsVerifiedTmuxRunner(t *testing.T) {
	oldList, oldOwner, oldVerify := listQueueRunnerProcessesFunc, runLegacyOwnerRemote, verifyTmuxQueueRunnerProcessesFunc
	oldAppend, oldSignal, oldWait := appendQueueCommand, signalQueueRunnerProcessFunc, waitQueueRunnerProcessesFunc
	t.Cleanup(func() {
		listQueueRunnerProcessesFunc, runLegacyOwnerRemote, verifyTmuxQueueRunnerProcessesFunc = oldList, oldOwner, oldVerify
		appendQueueCommand, signalQueueRunnerProcessFunc, waitQueueRunnerProcessesFunc = oldAppend, oldSignal, oldWait
	})
	processes := []QueueRunnerProcess{{PID: 301, ParentPID: 100}, {PID: 302, ParentPID: 101}}
	calls := 0
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) {
		calls++
		if calls == 1 {
			return processes, nil
		}
		return nil, nil
	}
	runLegacyOwnerRemote = func(string, string, time.Duration) (string, string, error) {
		return "RUNNER:301 PARENT:100 PANE:100", "", nil
	}
	verified := false
	verifyTmuxQueueRunnerProcessesFunc = func(_ string, got []QueueRunnerProcess) error { verified = len(got) == 2; return nil }
	appendQueueCommand = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
		if command.ExpectedRunnerPID != 301 {
			t.Errorf("expected stop pid 301, got %+v", command)
		}
		return nil
	}
	signalQueueRunnerProcessFunc = func(string, int) error { return nil }
	waitQueueRunnerProcessesFunc = func(string, []int) error { return nil }
	result, err := NewRunner("fake-host").StopQueueProcessesWithResult(SupervisorCheck{State: "unknown", Supported: true})
	if err != nil {
		t.Fatal(err)
	}
	if !result.SupervisorUnknown || !verified {
		t.Fatalf("result=%+v verified=%v", result, verified)
	}
}

func TestStopQueueProcessesUnknownSupervisorRefusesUnverifiedProcesses(t *testing.T) {
	oldList, oldVerify := listQueueRunnerProcessesFunc, verifyTmuxQueueRunnerProcessesFunc
	t.Cleanup(func() { listQueueRunnerProcessesFunc, verifyTmuxQueueRunnerProcessesFunc = oldList, oldVerify })
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) { return []QueueRunnerProcess{{PID: 301, ParentPID: 1}}, nil }
	verifyTmuxQueueRunnerProcessesFunc = func(string, []QueueRunnerProcess) error {
		t.Fatal("must refuse launchd-parented process before tmux check")
		return nil
	}
	_, err := NewRunner("fake-host").StopQueueProcessesWithResult(SupervisorCheck{State: "unknown", Supported: true})
	if err == nil || !strings.Contains(err.Error(), "status unknown; refusing") {
		t.Fatalf("error=%v", err)
	}
}

func TestStopQueueProcessesUnknownSupervisorRefusesInspectionFailure(t *testing.T) {
	oldList := listQueueRunnerProcessesFunc
	t.Cleanup(func() { listQueueRunnerProcessesFunc = oldList })
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) { return nil, errors.New("ps failed") }
	_, err := NewRunner("fake-host").StopQueueProcessesWithResult(SupervisorCheck{State: "unknown", Supported: true})
	if err == nil || !strings.Contains(err.Error(), "status unknown; refusing") {
		t.Fatalf("error=%v", err)
	}
}

// Where no boot supervisor applies (non-Darwin), an unknown state is not a
// reason to demand tmux ownership proof or to report an unknown supervisor.
func TestStopQueueProcessesUnsupportedHostSkipsSupervisorVerification(t *testing.T) {
	oldList, oldVerify, oldOwner := listQueueRunnerProcessesFunc, verifyTmuxQueueRunnerProcessesFunc, runLegacyOwnerRemote
	oldAppend, oldSignal, oldWait := appendQueueCommand, signalQueueRunnerProcessFunc, waitQueueRunnerProcessesFunc
	t.Cleanup(func() {
		listQueueRunnerProcessesFunc, verifyTmuxQueueRunnerProcessesFunc, runLegacyOwnerRemote = oldList, oldVerify, oldOwner
		appendQueueCommand, signalQueueRunnerProcessFunc, waitQueueRunnerProcessesFunc = oldAppend, oldSignal, oldWait
	})
	calls := 0
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) {
		calls++
		if calls == 1 {
			return []QueueRunnerProcess{{PID: 301, ParentPID: 100}}, nil
		}
		return nil, nil
	}
	verifyTmuxQueueRunnerProcessesFunc = func(string, []QueueRunnerProcess) error {
		t.Fatal("unsupported host must not require supervisor ownership verification")
		return nil
	}
	runLegacyOwnerRemote = func(string, string, time.Duration) (string, string, error) {
		return "RUNNER:301 PARENT:100 PANE:100", "", nil
	}
	appendQueueCommand = func(string, opsqueue.QueueCommand, opsqueue.AppendCommandOptions) error { return nil }
	signalQueueRunnerProcessFunc = func(string, int) error { return nil }
	waitQueueRunnerProcessesFunc = func(string, []int) error { return nil }
	result, err := NewRunner("linux-host").StopQueueProcessesWithResult(SupervisorCheck{State: "unknown"})
	if err != nil {
		t.Fatal(err)
	}
	if result.SupervisorUnknown || !result.Stopped {
		t.Fatalf("result=%+v, want stopped without an unknown-supervisor note", result)
	}
}

func TestStopThenStartKickstartsLoadedLaunchAgentAndWaitsForRunner(t *testing.T) {
	oldList, oldOwner := listQueueRunnerProcessesFunc, runLegacyOwnerRemote
	oldAppend, oldWait := appendQueueCommand, waitQueueRunnerProcessesFunc
	oldList, oldKickstart := listQueueRunnerProcessesFunc, kickstartQueueRunnerRemote
	t.Cleanup(func() {
		listQueueRunnerProcessesFunc, runLegacyOwnerRemote = oldList, oldOwner
		appendQueueCommand, waitQueueRunnerProcessesFunc = oldAppend, oldWait
		listQueueRunnerProcessesFunc, kickstartQueueRunnerRemote = oldList, oldKickstart
	})
	check := SupervisorCheck{Supported: true, Loaded: true, Current: true, UID: "501", State: "loaded-current", ServicePID: 301}
	listCalls := 0
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) {
		listCalls++
		if listCalls == 1 {
			return []QueueRunnerProcess{{PID: 301, ParentPID: 1}}, nil
		}
		return nil, nil
	}
	runLegacyOwnerRemote = func(string, string, time.Duration) (string, string, error) {
		return "RUNNER:301 PARENT:1 PANE:0", "", nil
	}
	appendQueueCommand = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
		if command.ExpectedRunnerPID != 301 {
			t.Errorf("stop command=%+v", command)
		}
		return nil
	}
	waitQueueRunnerProcessesFunc = func(string, []int) error { return nil }
	if err := NewRunner("fake-host").StopQueueProcesses(check); err != nil {
		t.Fatal(err)
	}
	if listCalls != 2 {
		t.Fatalf("process list calls=%d, want stop confirmation", listCalls)
	}
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) { return nil, nil }
	kickstartQueueRunnerRemote = func(host, command string, _ time.Duration) (string, string, error) {
		assertSafeKickstartCommand(t, host, command)
		return "RUNNER:started\n", "", nil
	}
	started, err := EnsureRunnerStartedWithSupervisorCheck("fake-host", "", check, false)
	if err != nil || !started {
		t.Fatalf("started=%v err=%v", started, err)
	}
}

func TestQueueUpdateKickstartsStoppedLoadedLaunchAgent(t *testing.T) {
	oldList, oldOwner := listQueueRunnerProcessesFunc, runLegacyOwnerRemote
	oldAppend, oldWait := appendQueueCommand, waitQueueRunnerProcessesFunc
	oldKickstart := kickstartQueueRunnerRemote
	t.Cleanup(func() {
		listQueueRunnerProcessesFunc, runLegacyOwnerRemote = oldList, oldOwner
		appendQueueCommand, waitQueueRunnerProcessesFunc = oldAppend, oldWait
		kickstartQueueRunnerRemote = oldKickstart
	})
	check := SupervisorCheck{Supported: true, Loaded: true, Current: true, UID: "501", State: "loaded-current", ServicePID: 301}
	listCalls := 0
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) {
		listCalls++
		if listCalls == 1 {
			return []QueueRunnerProcess{{PID: 301, ParentPID: 1}}, nil
		}
		return nil, nil
	}
	runLegacyOwnerRemote = func(string, string, time.Duration) (string, string, error) {
		return "RUNNER:301 PARENT:1 PANE:0", "", nil
	}
	appendQueueCommand = func(string, opsqueue.QueueCommand, opsqueue.AppendCommandOptions) error { return nil }
	waitQueueRunnerProcessesFunc = func(string, []int) error { return nil }
	if err := NewRunner("fake-host").StopQueueProcesses(check); err != nil {
		t.Fatal(err)
	}
	kickstarted := false
	kickstartQueueRunnerRemote = func(host, command string, _ time.Duration) (string, string, error) {
		assertSafeKickstartCommand(t, host, command)
		kickstarted = true
		return "RUNNER:started\n", "", nil
	}
	started, err := EnsureLoadedQueueRunnerStarted("fake-host", check)
	if err != nil || !started || !kickstarted {
		t.Fatalf("started=%v kickstarted=%v err=%v", started, kickstarted, err)
	}
}

func TestLoadedLiveRunnerDoesNotKickstart(t *testing.T) {
	oldList, oldKickstart := listQueueRunnerProcessesFunc, kickstartQueueRunnerRemote
	t.Cleanup(func() { listQueueRunnerProcessesFunc, kickstartQueueRunnerRemote = oldList, oldKickstart })
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) {
		return []QueueRunnerProcess{{PID: 201, ParentPID: 100}}, nil
	}
	kickstartQueueRunnerRemote = func(string, string, time.Duration) (string, string, error) {
		t.Fatal("live runner must not be kickstarted")
		return "", "", nil
	}
	started, err := EnsureLoadedQueueRunnerStarted("fake-host", SupervisorCheck{Supported: true, Loaded: true, UID: "501", State: "loaded-current"})
	if err != nil || started {
		t.Fatalf("started=%v err=%v", started, err)
	}
}

func TestKickstartWithoutRunnerEvidenceFails(t *testing.T) {
	oldList, oldKickstart := listQueueRunnerProcessesFunc, kickstartQueueRunnerRemote
	t.Cleanup(func() { listQueueRunnerProcessesFunc, kickstartQueueRunnerRemote = oldList, oldKickstart })
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) { return nil, nil }
	kickstartQueueRunnerRemote = func(string, string, time.Duration) (string, string, error) { return "", "", nil }
	started, err := EnsureLoadedQueueRunnerStarted("fake-host", SupervisorCheck{Supported: true, Loaded: true, UID: "501"})
	if err == nil || started || !strings.Contains(err.Error(), "without a verified runner process") {
		t.Fatalf("started=%v err=%v", started, err)
	}
}

func assertSafeKickstartCommand(t *testing.T, host, command string) {
	t.Helper()
	if host != "fake-host" || !strings.Contains(command, "launchctl kickstart 'gui/501/com.osteele.weft.queue-runner.default'") || strings.Contains(command, "kickstart -k") || !strings.Contains(command, "attempt=0") || !strings.Contains(command, "ps -axo command=") {
		t.Fatalf("unsafe/incomplete kickstart command: %s", command)
	}
}

func TestLegacyRunnerOwnerCommandUsesTmuxPathPrefix(t *testing.T) {
	command := legacyRunnerOwnerCommand()
	if !strings.Contains(command, ssh.TmuxCommand("display-message")) {
		t.Fatalf("legacy owner probe must use ssh.TmuxCommand PATH prefix: %s", command)
	}
}

func TestTmuxOwnershipCommandUsesTmuxPathPrefix(t *testing.T) {
	command := tmuxOwnershipCommand("weft-queue-default", []QueueRunnerProcess{{PID: 301}, {PID: 302}})
	if !strings.Contains(command, ssh.TmuxCommand("display-message")) {
		t.Fatalf("ownership check must use ssh.TmuxCommand's PATH prefix: %s", command)
	}
	if !strings.Contains(command, "for pid in 301 302;") {
		t.Fatalf("ownership check must cover every pid: %s", command)
	}
}

func TestParseQueueRunnerProcessesRequiresRunQueueCommand(t *testing.T) {
	got := parseQueueRunnerProcesses("301 10 /home/agent/.cache/weft/bin/weft-agent run-queue\n302 10 /home/agent/.cache/weft/bin/weft-agent run-job\n303 10 grep weft-agent run-queue\n")
	if len(got) != 1 || got[0].PID != 301 {
		t.Fatalf("processes = %+v, want only verified run-queue process", got)
	}
}

func TestStopQueueProcessesForHandoverUsesHandoverOp(t *testing.T) {
	oldList, oldOwner, oldAppend, oldWait := listQueueRunnerProcessesFunc, runLegacyOwnerRemote, appendQueueCommand, waitQueueRunnerProcessesFunc
	oldStatus, oldRestart := queueRunnerStatusForHandoverFunc, restartQueueRunnerForHandoverFunc
	t.Cleanup(func() {
		listQueueRunnerProcessesFunc, runLegacyOwnerRemote, appendQueueCommand, waitQueueRunnerProcessesFunc = oldList, oldOwner, oldAppend, oldWait
		queueRunnerStatusForHandoverFunc, restartQueueRunnerForHandoverFunc = oldStatus, oldRestart
	})
	check := SupervisorCheck{Supported: true, Loaded: true, State: "loaded-current", ServicePID: 301}
	queueRunnerStatusForHandoverFunc = func(*Runner, time.Duration) (*StatusInfo, error) {
		return &StatusInfo{QueueProtocolVersion: opsqueue.QueueProtocolVersion}, nil
	}
	restartQueueRunnerForHandoverFunc = func(*Runner) error { t.Fatal("new runner should not restart"); return nil }
	calls := 0
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) {
		calls++
		if calls == 1 {
			return []QueueRunnerProcess{{PID: 301, ParentPID: 1}}, nil
		}
		return nil, nil
	}
	runLegacyOwnerRemote = func(string, string, time.Duration) (string, string, error) {
		return "RUNNER:301 PARENT:1 PANE:0", "", nil
	}
	var got opsqueue.QueueCommand
	appendQueueCommand = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
		got = command
		return nil
	}
	waitQueueRunnerProcessesFunc = func(string, []int) error { return nil }
	if err := NewRunner("fake-host").StopQueueProcessesForHandover(check); err != nil {
		t.Fatal(err)
	}
	if got.Op != opsqueue.OpHandoverStop || got.ExpectedRunnerPID != 301 {
		t.Fatalf("handover command = %+v", got)
	}
}

func TestHandoverRestartsOldLiveRunnerBeforeSendingOperation(t *testing.T) {
	oldList, oldOwner, oldAppend, oldWait := listQueueRunnerProcessesFunc, runLegacyOwnerRemote, appendQueueCommand, waitQueueRunnerProcessesFunc
	oldStatus, oldRestart, oldSleep, oldTimeout := queueRunnerStatusForHandoverFunc, restartQueueRunnerForHandoverFunc, handoverProtocolSleepFunc, handoverProtocolWaitTimeout
	t.Cleanup(func() {
		listQueueRunnerProcessesFunc, runLegacyOwnerRemote, appendQueueCommand, waitQueueRunnerProcessesFunc = oldList, oldOwner, oldAppend, oldWait
		queueRunnerStatusForHandoverFunc, restartQueueRunnerForHandoverFunc = oldStatus, oldRestart
		handoverProtocolSleepFunc, handoverProtocolWaitTimeout = oldSleep, oldTimeout
	})
	setHandoverStopProcessFakes()
	var order []string
	versions := []int{opsqueue.QueueProtocolVersionHandoverStop - 1, opsqueue.QueueProtocolVersionHandoverStop}
	queueRunnerStatusForHandoverFunc = func(*Runner, time.Duration) (*StatusInfo, error) {
		version := versions[0]
		if len(versions) > 1 {
			versions = versions[1:]
		}
		return &StatusInfo{QueueProtocolVersion: version}, nil
	}
	restartQueueRunnerForHandoverFunc = func(*Runner) error { order = append(order, "restart"); return nil }
	handoverProtocolSleepFunc = func(time.Duration) {}
	appendQueueCommand = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
		if command.Op == opsqueue.OpHandoverStop {
			order = append(order, "handover")
		}
		return nil
	}
	if err := NewRunner("fake-host").StopQueueProcessesForHandover(SupervisorCheck{Supported: true, Loaded: true, State: "loaded-current", ServicePID: 301}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(order, ",") != "restart,handover" {
		t.Fatalf("operation order = %v, want restart before handover", order)
	}
}

func TestHandoverAbortsWhenOldProtocolPersists(t *testing.T) {
	oldList, oldOwner, oldAppend, oldWait := listQueueRunnerProcessesFunc, runLegacyOwnerRemote, appendQueueCommand, waitQueueRunnerProcessesFunc
	oldStatus, oldRestart, oldSleep, oldTimeout := queueRunnerStatusForHandoverFunc, restartQueueRunnerForHandoverFunc, handoverProtocolSleepFunc, handoverProtocolWaitTimeout
	t.Cleanup(func() {
		listQueueRunnerProcessesFunc, runLegacyOwnerRemote, appendQueueCommand, waitQueueRunnerProcessesFunc = oldList, oldOwner, oldAppend, oldWait
		queueRunnerStatusForHandoverFunc, restartQueueRunnerForHandoverFunc = oldStatus, oldRestart
		handoverProtocolSleepFunc, handoverProtocolWaitTimeout = oldSleep, oldTimeout
	})
	setHandoverStopProcessFakes()
	handoverProtocolWaitTimeout = time.Nanosecond
	handoverProtocolSleepFunc = func(time.Duration) {}
	queueRunnerStatusForHandoverFunc = func(*Runner, time.Duration) (*StatusInfo, error) { return &StatusInfo{QueueProtocolVersion: 4}, nil }
	restarts, appends := 0, 0
	restartQueueRunnerForHandoverFunc = func(*Runner) error { restarts++; return nil }
	appendQueueCommand = func(string, opsqueue.QueueCommand, opsqueue.AppendCommandOptions) error { appends++; return nil }
	err := NewRunner("fake-host").StopQueueProcessesForHandover(SupervisorCheck{Supported: true, Loaded: true, State: "loaded-current", ServicePID: 301})
	if err == nil || !strings.Contains(err.Error(), "handover aborted") {
		t.Fatalf("handover error = %v, want bounded protocol abort", err)
	}
	if restarts != 1 || appends != 0 {
		t.Fatalf("restarts=%d handover appends=%d, want restart only and leave tmux runner running", restarts, appends)
	}
}

func TestHandoverUsesCurrentProtocolWithoutRestart(t *testing.T) {
	oldList, oldOwner, oldAppend, oldWait := listQueueRunnerProcessesFunc, runLegacyOwnerRemote, appendQueueCommand, waitQueueRunnerProcessesFunc
	oldStatus, oldRestart := queueRunnerStatusForHandoverFunc, restartQueueRunnerForHandoverFunc
	t.Cleanup(func() {
		listQueueRunnerProcessesFunc, runLegacyOwnerRemote, appendQueueCommand, waitQueueRunnerProcessesFunc = oldList, oldOwner, oldAppend, oldWait
		queueRunnerStatusForHandoverFunc, restartQueueRunnerForHandoverFunc = oldStatus, oldRestart
	})
	setHandoverStopProcessFakes()
	queueRunnerStatusForHandoverFunc = func(*Runner, time.Duration) (*StatusInfo, error) {
		return &StatusInfo{QueueProtocolVersion: opsqueue.QueueProtocolVersion}, nil
	}
	restartQueueRunnerForHandoverFunc = func(*Runner) error { t.Fatal("current runner should not restart"); return nil }
	var got opsqueue.QueueCommand
	appendQueueCommand = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
		got = command
		return nil
	}
	if err := NewRunner("fake-host").StopQueueProcessesForHandover(SupervisorCheck{Supported: true, Loaded: true, State: "loaded-current", ServicePID: 301}); err != nil {
		t.Fatal(err)
	}
	if got.Op != opsqueue.OpHandoverStop || got.ProtocolVersion != opsqueue.QueueProtocolVersionHandoverStop {
		t.Fatalf("handover command = %+v", got)
	}
}

func setHandoverStopProcessFakes() {
	calls := 0
	listQueueRunnerProcessesFunc = func(string) ([]QueueRunnerProcess, error) {
		calls++
		if calls == 1 {
			return []QueueRunnerProcess{{PID: 301, ParentPID: 1}}, nil
		}
		return nil, nil
	}
	runLegacyOwnerRemote = func(string, string, time.Duration) (string, string, error) {
		return "RUNNER:301 PARENT:1 PANE:0", "", nil
	}
	waitQueueRunnerProcessesFunc = func(string, []int) error { return nil }
}
