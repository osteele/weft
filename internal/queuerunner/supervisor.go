package queuerunner

import (
	"encoding/base64"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/ssh"
)

const launchAgentLabel = "com.osteele.weft.queue-runner"

var (
	runSupervisorRemote        = ssh.RunWithTimeout
	kickstartQueueRunnerRemote = func(host, command string, timeout time.Duration) (string, string, error) {
		return runSupervisorRemote(host, command, timeout)
	}
)

// LaunchAgentLabel returns the launchd label unique to the queue.
func LaunchAgentLabel(queue string) string { return launchAgentLabel + "." + queue }

// RenderLaunchAgent returns an owner-writable per-user launchd plist.
func RenderLaunchAgent(queue, queueDir, logDir, runnerCommand string) []byte {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">` + "\n<plist version=\"1.0\">\n<dict>\n")
	stringKey := func(k, v string) { fmt.Fprintf(&b, "<key>%s</key><string>%s</string>\n", k, xmlEscape(v)) }
	stringKey("Label", LaunchAgentLabel(queue))
	home := filepath.Dir(filepath.Dir(filepath.Dir(queueDir)))
	b.WriteString("<key>EnvironmentVariables</key><dict>\n")
	stringKey("HOME", home)
	b.WriteString("</dict>\n<key>ProgramArguments</key><array>\n")
	for _, arg := range []string{"/bin/sh", "-lc", runnerCommand} {
		fmt.Fprintf(&b, "<string>%s</string>\n", xmlEscape(arg))
	}
	b.WriteString("</array>\n<key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>\n<key>RunAtLoad</key><true/>\n<key>ThrottleInterval</key><integer>30</integer>\n")
	stringKey("StandardOutPath", filepath.Join(logDir, "runner-default.log"))
	stringKey("StandardErrorPath", filepath.Join(logDir, "runner-default.log"))
	b.WriteString("</dict>\n</plist>\n")
	return []byte(b.String())
}

func xmlEscape(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;", "'", "&apos;")
	return r.Replace(s)
}

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }

// SupervisorCheck reports the current per-user launchd and plist state.
type SupervisorCheck struct {
	Supported         bool
	Loaded            bool
	Current           bool
	ServicePID        int
	User              string
	UID               string
	UserPlist         string
	DesiredPlist      string
	DomainUnavailable bool
	// NotLoaded records launchctl positively reporting the service absent,
	// which stays true when State is unknown because the plist could not be
	// compared.
	NotLoaded bool
	State     string
}

// SupervisorProbeCommand preserves launchctl's three-way result and compares
// the installed user plist with the desired definition without replacing it.
func SupervisorProbeCommand(label, uid, userPlist, desiredPlist string) string {
	service := shellQuote("gui/" + uid + "/" + label)
	plist := shellQuote(userPlist)
	encoded := base64.StdEncoding.EncodeToString([]byte(desiredPlist))
	return "load_output=$(launchctl print " + service + " 2>&1); load_status=$?; " +
		"if [ $load_status -eq 0 ]; then echo LOAD:loaded; printf '%s\n' \"$load_output\" | awk '$1==\"pid\" && $2==\"=\" {print \"SERVICE_PID:\" $3; exit}'; " +
		"elif printf '%s\n' \"$load_output\" | grep -Eqi 'Could not find domain|Domain does not support specified action'; then echo LOAD:domain-unavailable; " +
		"elif [ $load_status -eq 113 ] || printf '%s\n' \"$load_output\" | grep -Fq 'Could not find service'; then echo LOAD:not-loaded; " +
		"else echo LOAD:unknown; fi; " +
		"if [ ! -e " + plist + " ]; then echo PLIST:missing; " +
		"elif [ ! -r " + plist + " ]; then echo PLIST:unknown; " +
		"else printf %s " + shellQuote(encoded) + " | base64 -D | cmp -s " + plist + " -; cmp_status=$?; " +
		"if [ $cmp_status -eq 0 ]; then echo PLIST:current; " +
		"elif [ $cmp_status -eq 1 ]; then echo PLIST:outdated; " +
		"else echo PLIST:unknown; fi; fi"
}

func ParseSupervisorProbe(output string) (loadState, plistState string) {
	loadState, plistState = "unknown", "unknown"
	for _, line := range strings.Split(output, "\n") {
		switch strings.TrimSpace(line) {
		case "LOAD:loaded":
			loadState = "loaded"
		case "LOAD:not-loaded":
			loadState = "not-loaded"
		case "LOAD:domain-unavailable":
			loadState = "domain-unavailable"
		case "LOAD:unknown":
			loadState = "unknown"
		case "PLIST:current":
			plistState = "current"
		case "PLIST:outdated":
			plistState = "outdated"
		case "PLIST:missing":
			plistState = "missing"
		case "PLIST:unknown":
			plistState = "unknown"
		}
	}
	return loadState, plistState
}

// CheckLaunchAgent probes the queue runner's per-user LaunchAgent. It does not
// alter the existing plist or load/unload the service.
func CheckLaunchAgent(host, runnerCommand string) (SupervisorCheck, error) {
	var result SupervisorCheck
	result.State = "unknown"
	osName, _, err := runSupervisorRemote(host, "uname -s", 10*time.Second)
	if err != nil {
		return result, fmt.Errorf("detect remote operating system: %w", err)
	}
	if strings.TrimSpace(osName) != "Darwin" {
		return result, nil
	}
	result.Supported = true
	user, _, err := runSupervisorRemote(host, "id -un", 10*time.Second)
	if err != nil {
		return result, fmt.Errorf("detect runner user: %w", err)
	}
	uid, _, err := runSupervisorRemote(host, "id -u", 10*time.Second)
	if err != nil {
		return result, fmt.Errorf("detect runner uid: %w", err)
	}
	home, _, err := runSupervisorRemote(host, `printf '%s' "$HOME"`, 10*time.Second)
	if err != nil {
		return result, fmt.Errorf("detect runner home: %w", err)
	}
	result.User, result.UID = strings.TrimSpace(user), strings.TrimSpace(uid)
	home = strings.TrimSpace(home)
	queueDir := filepath.Join(home, ".cache", "weft", "queue")
	result.UserPlist = filepath.Join(home, "Library", "LaunchAgents", LaunchAgentLabel("default")+".plist")
	plist := RenderLaunchAgent("default", queueDir, queueDir, runnerCommand)
	result.DesiredPlist = string(plist)
	probe := SupervisorProbeCommand(LaunchAgentLabel("default"), result.UID, result.UserPlist, string(plist))
	out, _, err := runSupervisorRemote(host, probe, 10*time.Second)
	if err != nil {
		return result, fmt.Errorf("inspect LaunchAgent: %w", err)
	}
	loadState, plistState := ParseSupervisorProbe(out)
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "SERVICE_PID:") {
			result.ServicePID, _ = strconv.Atoi(strings.TrimPrefix(line, "SERVICE_PID:"))
		}
	}
	result.Loaded = loadState == "loaded"
	result.DomainUnavailable = loadState == "domain-unavailable"
	result.NotLoaded = loadState == "not-loaded"
	// Load state is classified before plist freshness: without a GUI domain
	// the service cannot be loaded, whatever the plist on disk says.
	switch {
	case result.DomainUnavailable:
		result.State = "unknown"
	case loadState == "unknown" || plistState == "unknown":
		result.State = "unknown"
	case loadState == "not-loaded":
		result.State = "not-installed"
	case plistState == "current":
		result.Loaded, result.Current, result.State = true, true, "loaded-current"
	default:
		result.Loaded, result.State = true, "loaded-outdated"
	}
	return result, nil
}

// BootstrapQueueRunnerSupervisor performs a fenced tmux handover before
// bootstrap while preserving active Running entries for the successor.
func BootstrapQueueRunnerSupervisor(host string, check SupervisorCheck, tmuxPresent bool) (SupervisorCheck, error) {
	needsHandover := (!check.Loaded && (check.State == "not-installed" || check.DomainUnavailable) && tmuxPresent) || check.State == "loaded-outdated"
	if needsHandover {
		if err := stopQueueRunnersForBootstrapFunc(host, check, tmuxPresent); err != nil {
			return check, fmt.Errorf("stop queue runners before LaunchAgent bootstrap: %w", err)
		}
	}
	return EnsureLaunchAgent(host, check)
}

// EnsureLaunchAgent writes the user-owned plist and bootstraps it, or replaces
// a loaded outdated definition after the runner has safely handed over active state.
func EnsureLaunchAgent(host string, check SupervisorCheck) (SupervisorCheck, error) {
	if !check.Supported || check.UserPlist == "" || check.UID == "" {
		return check, fmt.Errorf("incomplete LaunchAgent probe")
	}
	label := LaunchAgentLabel("default")
	encoded := ""
	// Regenerate only from the exact command captured by CheckLaunchAgent via an
	// encoded plist field carried in the check's internal probe payload.
	encoded = check.DesiredPlist
	if encoded == "" {
		return check, fmt.Errorf("LaunchAgent definition missing from probe")
	}
	tmp := check.UserPlist + ".weft-install"
	write := "umask 022 && mkdir -p -m 755 " + shellQuote(filepath.Dir(check.UserPlist)) + " && chmod 755 " + shellQuote(filepath.Dir(check.UserPlist)) + " && printf %s " + shellQuote(base64.StdEncoding.EncodeToString([]byte(encoded))) + " | base64 -D > " + shellQuote(tmp) + " && chmod 644 " + shellQuote(tmp)
	command := write + " && "
	if check.Loaded {
		command += "launchctl bootout " + shellQuote("gui/"+check.UID+"/"+label) + " && "
	}
	command += "mv " + shellQuote(tmp) + " " + shellQuote(check.UserPlist) + " && launchctl bootstrap " + shellQuote("gui/"+check.UID) + " " + shellQuote(check.UserPlist)
	out, stderr, err := runSupervisorRemote(host, command, 30*time.Second)
	if err != nil {
		if IsLaunchAgentDomainError(out + "\n" + stderr) {
			check.State = "needs-gui-session"
			check.Loaded = false
			return check, nil
		}
		return check, fmt.Errorf("load queue runner LaunchAgent: %s: %w", strings.TrimSpace(stderr), err)
	}
	check.Loaded, check.Current, check.State = true, true, "loaded-current"
	return check, nil
}

// KickstartQueueRunnerSupervisor starts an already-loaded LaunchAgent only when
// its runner is absent. It deliberately omits launchctl's -k option, and waits
// for queue-runner PID/command evidence before reporting success.
func KickstartQueueRunnerSupervisor(host string, check SupervisorCheck) (bool, error) {
	if !check.Supported || !check.Loaded || check.UID == "" {
		return false, fmt.Errorf("cannot kickstart an unloaded or incomplete queue runner LaunchAgent")
	}
	service := shellQuote("gui/" + check.UID + "/" + LaunchAgentLabel("default"))
	alive := runnerProcessAliveCommand()
	command := "if [ \"$(" + alive + ")\" = alive ]; then echo RUNNER:already-alive; exit 0; fi; launchctl kickstart " + service + " || exit $?; attempt=0; while [ \"$attempt\" -lt 40 ]; do if [ \"$(" + alive + ")\" = alive ]; then echo RUNNER:started; exit 0; fi; attempt=$((attempt+1)); sleep 0.25; done; echo 'queue runner did not appear after LaunchAgent kickstart' >&2; exit 1"
	out, stderr, err := kickstartQueueRunnerRemote(host, command, 15*time.Second)
	if err != nil {
		return false, fmt.Errorf("kickstart queue runner LaunchAgent: %s%w", strings.TrimSpace(stderr), err)
	}
	if strings.Contains(out, "RUNNER:started") {
		return true, nil
	}
	if strings.Contains(out, "RUNNER:already-alive") {
		return false, nil
	}
	return false, fmt.Errorf("kickstart queue runner LaunchAgent returned without a verified runner process")
}

func IsLaunchAgentDomainError(output string) bool {
	output = strings.ToLower(output)
	return strings.Contains(output, "domain does not support specified action") || strings.Contains(output, "could not find domain")
}

func SupervisorStatus(check SupervisorCheck) string {
	if !check.Supported {
		return "boot supervision not supported on this operating system; using tmux"
	}
	if check.State == "needs-gui-session" {
		return "boot supervisor needs an auto-login GUI session for " + check.User
	}
	if check.Loaded && check.Current {
		return "LaunchAgent loaded"
	}
	if check.State == "unknown" {
		return "boot supervisor status unknown"
	}
	return "LaunchAgent needs bootstrap"
}
