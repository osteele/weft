package daemoncontrol

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"text/template"
	"time"
)

var plistTemplate = template.Must(template.New("daemon-plist").Parse(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>{{.Label}}</string>
	<key>ProgramArguments</key>
	<array>
		<string>{{.Binary}}</string>
		<string>daemon</string>
		<string>run</string>
	</array>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PATH</key>
		<string>{{.Path}}</string>
		{{if .XDGConfigHome}}<key>XDG_CONFIG_HOME</key>
		<string>{{.XDGConfigHome}}</string>{{end}}
		{{if .XDGStateHome}}<key>XDG_STATE_HOME</key>
		<string>{{.XDGStateHome}}</string>{{end}}
		{{if .XDGDataHome}}<key>XDG_DATA_HOME</key>
		<string>{{.XDGDataHome}}</string>{{end}}
		{{if .XDGCacheHome}}<key>XDG_CACHE_HOME</key>
		<string>{{.XDGCacheHome}}</string>{{end}}
	</dict>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<key>StandardOutPath</key>
	<string>{{.StdoutLog}}</string>
	<key>StandardErrorPath</key>
	<string>{{.StderrLog}}</string>
</dict>
</plist>
`))

type plistData struct {
	Label         string
	Binary        string
	Path          string
	XDGConfigHome string
	XDGStateHome  string
	XDGDataHome   string
	XDGCacheHome  string
	StdoutLog     string
	StderrLog     string
}

func absoluteEnvDir(name string) string {
	dir := strings.TrimSpace(os.Getenv(name))
	if !filepath.IsAbs(dir) {
		return ""
	}
	return dir
}

func launchdEnvironmentPath(home string) string {
	parts := strings.Split(os.Getenv("PATH"), string(os.PathListSeparator))
	for _, dir := range []string{
		filepath.Join(home, ".local", "bin"),
		filepath.Join(home, "bin"),
		"/opt/homebrew/bin",
		"/usr/local/bin",
		"/usr/bin",
		"/bin",
		"/usr/sbin",
		"/sbin",
	} {
		parts = append(parts, dir)
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(parts))
	for _, dir := range parts {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			continue
		}
		if _, ok := seen[dir]; ok {
			continue
		}
		seen[dir] = struct{}{}
		out = append(out, dir)
	}
	return strings.Join(out, string(os.PathListSeparator))
}

func IsInstalled(paths Paths) bool {
	_, err := os.Stat(paths.PlistFile)
	return err == nil
}

func Install(paths Paths) error {
	_, err := InstallTransition(paths, 5*time.Second)
	return err
}

func InstallTransition(paths Paths, stopTimeout time.Duration) (TransitionResult, error) {
	var result TransitionResult
	installed := IsInstalled(paths)
	result.WasInstalled = installed
	if installed {
		before, _ := CurrentStatus(paths)
		if err := Unload(paths); err != nil {
			return result, err
		}
		pid, hadProcess, err := StopPID(paths, stopTimeout)
		if err != nil {
			return result, err
		}
		if pid == 0 && before.PID > 0 && !daemonProcessLive(before.PID) {
			pid = before.PID
			hadProcess = before.Live
		}
		result.OldPID = pid
		result.HadProcess = hadProcess
	}
	binary, err := os.Executable()
	if err != nil {
		return result, fmt.Errorf("find executable: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(binary); err == nil {
		binary = resolved
	}
	if err := os.MkdirAll(filepath.Dir(paths.PIDFile), 0o755); err != nil {
		return result, err
	}
	if err := os.MkdirAll(filepath.Dir(paths.PlistFile), 0o755); err != nil {
		return result, err
	}
	return result, writeLaunchdPlist(paths, binary)
}

func writeLaunchdPlist(paths Paths, binary string) error {
	home, _ := os.UserHomeDir()
	f, err := os.Create(paths.PlistFile)
	if err != nil {
		return err
	}
	if err := plistTemplate.Execute(f, plistData{
		Label:         Label,
		Binary:        binary,
		Path:          launchdEnvironmentPath(home),
		XDGConfigHome: absoluteEnvDir("XDG_CONFIG_HOME"),
		XDGStateHome:  absoluteEnvDir("XDG_STATE_HOME"),
		XDGDataHome:   absoluteEnvDir("XDG_DATA_HOME"),
		XDGCacheHome:  absoluteEnvDir("XDG_CACHE_HOME"),
		StdoutLog:     paths.StdoutLog,
		StderrLog:     paths.StderrLog,
	}); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return Load(context.Background(), paths)
}

func Uninstall(paths Paths) error {
	_ = Unload(paths)
	if err := os.Remove(paths.PlistFile); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func Load(ctx context.Context, paths Paths) error {
	out, err := exec.CommandContext(ctx, "launchctl", "load", paths.PlistFile).CombinedOutput()
	if err == nil {
		return nil
	}
	text := strings.TrimSpace(string(out))
	if strings.Contains(text, "already loaded") || strings.Contains(text, "Load failed: 5") {
		return exec.CommandContext(ctx, "launchctl", "start", Label).Run()
	}
	if text == "" {
		return err
	}
	return fmt.Errorf("launchctl load: %s: %w", text, err)
}

func Unload(paths Paths) error {
	out, err := exec.Command("launchctl", "unload", paths.PlistFile).CombinedOutput()
	if err == nil {
		return nil
	}
	text := strings.TrimSpace(string(out))
	if strings.Contains(text, "Could not find specified service") ||
		strings.Contains(text, "Unload failed: 5") ||
		strings.Contains(text, "No such process") {
		return nil
	}
	if text == "" {
		return err
	}
	return fmt.Errorf("launchctl unload: %s: %w", text, err)
}
