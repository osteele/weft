package cloud

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// selfDestroyFunc extracts the _weft_self_destroy function from
// DefaultOnStartCmd so tests can execute it with stubbed provider
// credentials and a stub curl/wget on PATH.
func selfDestroyFunc(t *testing.T) string {
	t.Helper()
	start := strings.Index(DefaultOnStartCmd, "_weft_self_destroy() {")
	if start < 0 {
		t.Fatal("_weft_self_destroy not defined in DefaultOnStartCmd")
	}
	rest := DefaultOnStartCmd[start:]
	end := strings.Index(rest, "\n}\n")
	if end < 0 {
		t.Fatal("could not find end of _weft_self_destroy")
	}
	return rest[:end+3]
}

func TestDefaultOnStartCmdSyntax(t *testing.T) {
	for name, script := range map[string]string{
		"default":  DefaultOnStartCmd,
		"r2":       R2BootstrapOnStartCmd("campaigns/1/bootstrap.sh"),
		"template": R2BootstrapTemplateStartCmd(),
	} {
		path := filepath.Join(t.TempDir(), "onstart.sh")
		if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
			t.Fatalf("%s: write script: %v", name, err)
		}
		out, err := exec.Command("bash", "-n", path).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: bash -n: %v\n%s", name, err, out)
		}
	}
}

func TestSelfDestroyCalledOnlyOnRcloneMissingPath(t *testing.T) {
	// Exactly one definition and one call site.
	if n := strings.Count(DefaultOnStartCmd, "_weft_self_destroy"); n != 2 {
		t.Fatalf("_weft_self_destroy appears %d times, want 2 (definition + call):\n%s", n, DefaultOnStartCmd)
	}
	callLine := "command -v rclone >/dev/null || { _weft_stage rclone-missing-exit; _weft_self_destroy;"
	if !strings.Contains(DefaultOnStartCmd, callLine) {
		t.Errorf("self-destroy is not wired to the rclone-missing exit path:\n%s", DefaultOnStartCmd)
	}
}

// runSelfDestroy executes the extracted _weft_self_destroy with the given
// environment and a stub curl (and wget) on PATH that appends its argv to the
// returned log file. Returns the stub's recorded invocations.
func runSelfDestroy(t *testing.T, env []string) string {
	t.Helper()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "calls.log")
	stub := "#!/bin/bash\nprintf '%s\\n' \"$*\" >> \"" + logPath + "\"\n"
	for _, tool := range []string{"curl", "wget"} {
		if err := os.WriteFile(filepath.Join(dir, tool), []byte(stub), 0o700); err != nil {
			t.Fatalf("write stub %s: %v", tool, err)
		}
	}
	script := selfDestroyFunc(t) + "\n_weft_self_destroy\n"
	scriptPath := filepath.Join(dir, "run.sh")
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf("write script: %v", err)
	}
	cmd := exec.Command("bash", scriptPath)
	cmd.Env = append([]string{"PATH=" + dir}, env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("run self-destroy: %v\n%s", err, out)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return ""
		}
		t.Fatalf("read stub log: %v", err)
	}
	return string(data)
}

func TestSelfDestroyVastaiCredentials(t *testing.T) {
	calls := runSelfDestroy(t, []string{
		"CONTAINER_API_KEY=vast-key",
		"CONTAINER_ID=4242",
	})
	want := "-fsS -m 20 -X DELETE -H Authorization: Bearer vast-key https://console.vast.ai/api/v0/instances/4242/"
	if !strings.Contains(calls, want) {
		t.Errorf("vastai destroy call = %q, want substring %q", calls, want)
	}
	if strings.Contains(calls, "runpod.io") {
		t.Errorf("vastai credentials must not call the RunPod API: %q", calls)
	}
}

func TestSelfDestroyRunpodCredentials(t *testing.T) {
	calls := runSelfDestroy(t, []string{
		"RUNPOD_API_KEY=runpod-key",
		"RUNPOD_POD_ID=pod-99",
	})
	want := "-fsS -m 20 -X DELETE -H Authorization: Bearer runpod-key https://api.runpod.io/v2/pods/pod-99"
	if !strings.Contains(calls, want) {
		t.Errorf("runpod destroy call = %q, want substring %q", calls, want)
	}
	if strings.Contains(calls, "vast.ai") {
		t.Errorf("runpod credentials must not call the Vast.ai API: %q", calls)
	}
}

func TestSelfDestroyNoCredentials(t *testing.T) {
	if calls := runSelfDestroy(t, nil); calls != "" {
		t.Errorf("self-destroy with no provider credentials made API calls: %q", calls)
	}
}

func TestSelfDestroyWgetFallback(t *testing.T) {
	// curl absent from PATH (only the wget stub is installed).
	dir := t.TempDir()
	logPath := filepath.Join(dir, "calls.log")
	stub := "#!/bin/bash\nprintf '%s\\n' \"$*\" >> \"" + logPath + "\"\n"
	if err := os.WriteFile(filepath.Join(dir, "wget"), []byte(stub), 0o700); err != nil {
		t.Fatalf("write wget stub: %v", err)
	}
	script := selfDestroyFunc(t) + "\n_weft_self_destroy\n"
	scriptPath := filepath.Join(dir, "run.sh")
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf("write script: %v", err)
	}
	cmd := exec.Command("bash", scriptPath)
	cmd.Env = []string{"PATH=" + dir, "CONTAINER_API_KEY=vast-key", "CONTAINER_ID=4242"}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("run self-destroy: %v\n%s", err, out)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("wget fallback made no call: %v", err)
	}
	if !strings.Contains(string(data), "https://console.vast.ai/api/v0/instances/4242/") {
		t.Errorf("wget fallback call = %q, want the vastai destroy URL", data)
	}
}
