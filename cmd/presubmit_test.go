package cmd

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/spf13/cobra"
)

func TestMergeSubmitHooksUserBeforeProject(t *testing.T) {
	merged := mergeSubmitHooks(
		[]config.SubmitHookConfig{{ID: "user"}},
		[]config.SubmitHookConfig{{ID: "project"}},
	)
	if len(merged) != 2 || merged[0].ID != "user" || merged[1].ID != "project" {
		t.Fatalf("merged hook order = %#v", merged)
	}
}

func TestSubmitHookBudgetScalesAndClamps(t *testing.T) {
	for _, tc := range []struct {
		name string
		load float64
		cpus int
		want time.Duration
	}{
		{name: "minimum", load: 0.2, cpus: 4, want: 60 * time.Second},
		{name: "middle", load: 8, cpus: 4, want: 120 * time.Second},
		{name: "cap", load: 32, cpus: 4, want: 360 * time.Second},
		{name: "zero cpus", load: 32, cpus: 0, want: 60 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := submitHookBudget(60, tc.load, tc.cpus); got != tc.want {
				t.Fatalf("budget = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestSubmitHooksBlockWarnUnavailableAndMatch(t *testing.T) {
	dir := t.TempDir()
	stub := filepath.Join(dir, "hook.sh")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nprintf '%s\\n' \"$WEFT_SUBMIT_DIR|$WEFT_SUBMIT_COMMAND|$WEFT_SUBMIT_SCRIPTS|$WEFT_SUBMIT_PROJECT\"\nexit \"${HOOK_STATUS:-0}\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	scripts := []string{"main.py", "other.txt"}
	hook := config.SubmitHookConfig{ID: "check", Command: []string{stub}, Match: []string{"*.py"}}
	var out bytes.Buffer
	if err := runSubmitHooks(&out, []config.SubmitHookConfig{hook}, dir, "python main.py", "proj", scripts); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "passed") {
		t.Fatalf("missing passed output: %s", out.String())
	}
	t.Setenv("HOOK_STATUS", "1")
	out.Reset()
	if err := runSubmitHooks(&out, []config.SubmitHookConfig{hook}, dir, "python main.py", "proj", scripts); err == nil || !strings.Contains(err.Error(), "check") || !strings.Contains(err.Error(), "--no-verify") {
		t.Fatalf("block result = %v", err)
	}
	warn := hook
	warn.Mode = "warn"
	out.Reset()
	if err := runSubmitHooks(&out, []config.SubmitHookConfig{warn}, dir, "python main.py", "proj", scripts); err != nil {
		t.Fatalf("warn hook blocked: %v", err)
	}
	if !strings.Contains(out.String(), "warning:") || !strings.Contains(out.String(), dir+"|python main.py|main.py|proj") {
		t.Fatalf("warn/environment output = %q", out.String())
	}
	unavailable := hook
	unavailable.Command = []string{"/bin/sh", "-c", "exit 3"}
	out.Reset()
	if err := runSubmitHooks(&out, []config.SubmitHookConfig{unavailable}, dir, "python main.py", "proj", scripts); err != nil || !strings.Contains(out.String(), "unavailable") {
		t.Fatalf("exit 3: err=%v output=%q", err, out.String())
	}
	out.Reset()
	hook.Match = []string{"*.ipynb"}
	if err := runSubmitHooks(&out, []config.SubmitHookConfig{hook}, dir, "python main.py", "proj", scripts); err != nil || !strings.Contains(out.String(), "skipped") {
		t.Fatalf("unmatched hook: err=%v output=%q", err, out.String())
	}
}

func TestSnapshotPreflightRequiresStagedInputs(t *testing.T) {
	dir := t.TempDir()
	for path, content := range map[string]string{
		"output/result.csv":     "x",
		"output/space file.csv": "x",
		"input/data.csv":        "x",
	} {
		full := filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var out bytes.Buffer
	if err := runSnapshotPreflight(&out, dir, "cat output/result.csv", nil, nil); err == nil || !strings.Contains(err.Error(), "output/result.csv") || !strings.Contains(err.Error(), "--no-verify") {
		t.Fatalf("excluded path result = %v", err)
	}
	if err := runSnapshotPreflight(&out, dir, `cat "output/space file.csv"`, nil, nil); err == nil || !strings.Contains(err.Error(), "output/space file.csv") {
		t.Fatalf("quoted excluded path result = %v", err)
	}
	if err := runSnapshotPreflight(&out, dir, "cat output/result.csv", []string{"output/result.csv"}, nil); err == nil || !strings.Contains(err.Error(), "output/result.csv") {
		t.Fatalf("plain input that is not staged was accepted: %v", err)
	}
	if err := runSnapshotPreflight(&out, dir, "cat output/result.csv", []string{"local:output/result.csv"}, nil); err != nil {
		t.Fatalf("staged local input refused: %v", err)
	}
	if err := runSnapshotPreflight(&out, dir, "cat input/data.csv", nil, nil); err != nil {
		t.Fatalf("included path refused: %v", err)
	}
}

func TestSnapshotPreflightChecksQuotedFlagValue(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "output", "result.csv")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := runSnapshotPreflight(&bytes.Buffer{}, dir, `python --data="output/result.csv"`, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "output/result.csv") {
		t.Fatalf("quoted flag value result = %v", err)
	}
}

func TestSubmitHookTimeoutWarnsAndContinues(t *testing.T) {
	dir := t.TempDir()
	stub := filepath.Join(dir, "slow.sh")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nsleep 10\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	oldLoad, oldCPUs := submitHookLoadAvg1, submitHookCPUCount
	submitHookLoadAvg1 = func() float64 { return 0 }
	submitHookCPUCount = func() int { return 1 }
	t.Cleanup(func() {
		submitHookLoadAvg1, submitHookCPUCount = oldLoad, oldCPUs
	})
	hook := config.SubmitHookConfig{ID: "slow", Command: []string{stub}, Timeout: 1}
	var out bytes.Buffer
	if err := runSubmitHooks(&out, []config.SubmitHookConfig{hook}, dir, "true", "proj", nil); err != nil {
		t.Fatalf("timeout blocked submission: %v", err)
	}
	if !strings.Contains(out.String(), "timed out") || !strings.Contains(out.String(), "unknown") {
		t.Fatalf("timeout output = %q", out.String())
	}
}

func TestNoVerifySkipsChecksAndRecordsAttribute(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(dir, "output", "hidden.txt")
	if err := os.MkdirAll(filepath.Dir(outside), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outside, []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	failing := config.SubmitHookConfig{ID: "fail", Command: []string{"/bin/sh", "-c", "exit 1"}}
	attributes, err := runPreSubmitChecksOrSkip(&bytes.Buffer{}, []config.SubmitHookConfig{failing}, dir, "cat output/hidden.txt", "proj", nil, nil, true, nil)
	if err != nil || attributes["no_verify"] != "true" {
		t.Fatalf("skip result: attributes=%#v err=%v", attributes, err)
	}
}

func TestInstallPythonHooksIsIdempotentAndPreservesConfig(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	configPath := filepath.Join(home, ".config", "weft", "config.toml")
	if err := os.MkdirAll(filepath.Dir(configPath), 0o755); err != nil {
		t.Fatal(err)
	}
	const existing = "show_usage_hints = true\n\n[cli]\ntimezone = \"UTC\"\n"
	if err := os.WriteFile(configPath, []byte(existing), 0o644); err != nil {
		t.Fatal(err)
	}
	restore := config.SetConfigPathsForTesting(configPath, "")
	defer restore()
	var out bytes.Buffer
	command := &cobra.Command{}
	command.SetOut(&out)
	if err := installPythonHooks(command, nil); err != nil {
		t.Fatal(err)
	}
	first, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(first), "show_usage_hints = true") || !strings.Contains(string(first), "python-ruff") || !strings.Contains(string(first), "python-ty") {
		t.Fatalf("installed config did not preserve/add expected content: %s", first)
	}
	info, err := os.Stat(filepath.Join(home, ".config", "weft", "hooks", "python-check"))
	if err != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("hook mode = %v, err = %v", info, err)
	}
	out.Reset()
	if err := installPythonHooks(command, nil); err != nil {
		t.Fatal(err)
	}
	second, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) {
		t.Fatalf("second install changed config\nfirst:\n%s\nsecond:\n%s", first, second)
	}
}

func TestHooksInstallPythonRunsThroughCobra(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	configPath := filepath.Join(home, ".config", "weft", "config.toml")
	restore := config.SetConfigPathsForTesting(configPath, "")
	defer restore()

	t.Cleanup(func() {
		rootCmd.SetArgs(nil)
		rootCmd.SetOut(nil)
		rootCmd.SetErr(nil)
	})
	var out bytes.Buffer
	rootCmd.SetOut(&out)
	rootCmd.SetErr(&out)
	rootCmd.SetArgs([]string{"hooks", "install", "python"})
	if err := rootCmd.Execute(); err != nil {
		t.Fatalf("execute weft hooks install python: %v", err)
	}
	if !strings.Contains(out.String(), "python-ruff") || !strings.Contains(out.String(), "python-ty") {
		t.Fatalf("install output = %q", out.String())
	}
	if _, err := os.Stat(filepath.Join(home, ".config", "weft", "hooks", "python-check")); err != nil {
		t.Fatalf("python-check was not installed: %v", err)
	}
}

func TestNormalSubmitChecksClearInheritedNoVerifyAttribute(t *testing.T) {
	attributes := map[string]string{"no_verify": "true", "copied": "value"}
	got, err := runPreSubmitChecksOrSkip(&bytes.Buffer{}, nil, t.TempDir(), "echo ok", "proj", nil, nil, false, attributes)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := got["no_verify"]; exists {
		t.Fatalf("normal submission retained inherited no_verify attribute: %#v", got)
	}
	if got["copied"] != "value" {
		t.Fatalf("unrelated inherited attribute lost: %#v", got)
	}
}

func TestSkySubmitNoVerifySkipsScriptMetadataScan(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	configPath := filepath.Join(home, ".config", "weft", "config.toml")
	if err := os.MkdirAll(filepath.Dir(configPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	restore := config.SetConfigPathsForTesting(configPath, "")
	defer restore()

	dir := t.TempDir()
	script := filepath.Join(dir, "bad.py")
	if err := os.WriteFile(script, []byte("# /// script\n# [tool.weft\n# ///\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	attributes, err := prepareSkySubmitChecks(&bytes.Buffer{}, dir, "python bad.py", "proj", true)
	if err != nil || attributes["no_verify"] != "true" {
		t.Fatalf("no-verify metadata scan result: attributes=%#v err=%v", attributes, err)
	}
	if _, err := prepareSkySubmitChecks(&bytes.Buffer{}, dir, "python bad.py", "proj", false); err == nil {
		t.Fatal("normal SkyPilot submission accepted malformed script metadata")
	}
}

func TestSubmitHookReceivesQuotedPythonScriptPath(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "space file.py"), []byte("print('ok')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stub := filepath.Join(dir, "hook.sh")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nprintf '%s\\n' \"$WEFT_SUBMIT_SCRIPTS\"\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	hook := config.SubmitHookConfig{ID: "quoted-python", Command: []string{stub}, Match: []string{"*.py"}, Mode: "warn"}
	var out bytes.Buffer
	if err := runPreSubmitChecks(&out, []config.SubmitHookConfig{hook}, dir, `python "space file.py"`, "proj", nil, nil); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "space file.py") || strings.Contains(out.String(), "\nfile.py") {
		t.Fatalf("quoted script path was misidentified: %q", out.String())
	}
}

func TestSubmitHooksResolveLeadingCDScriptAndPreflight(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte("sub/output/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "sub", "train.py")
	excluded := filepath.Join(dir, "sub", "output", "data.csv")
	if err := os.MkdirAll(filepath.Dir(script), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(excluded), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(script, []byte("print('ok')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(excluded, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	stub := filepath.Join(dir, "hook.sh")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nprintf '%s\\n' \"$WEFT_SUBMIT_SCRIPTS\"\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	hook := config.SubmitHookConfig{ID: "cd-path", Command: []string{stub}, Mode: "warn"}
	var out bytes.Buffer
	err := runPreSubmitChecks(&out, []config.SubmitHookConfig{hook}, dir, "cd sub && python train.py output/data.csv", "proj", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "sub/output/data.csv") {
		t.Fatalf("preflight did not resolve the effective command directory: %v", err)
	}
	if !strings.Contains(out.String(), "sub/train.py") {
		t.Fatalf("hook did not receive the resolved script path: %q", out.String())
	}
}

func TestSubmitHookResolvesPayloadEntrypointToCapturedSource(t *testing.T) {
	for _, tc := range []struct{ name, variable string }{{"unbraced", "$WEFT_PAYLOAD_DIR"}, {"braced", "${WEFT_PAYLOAD_DIR}"}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			source := filepath.Join(dir, "historical.py")
			if err := os.WriteFile(source, []byte("print('captured source')\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			stub := filepath.Join(dir, "hook.sh")
			checked := filepath.Join(dir, "checked")
			if err := os.WriteFile(stub, []byte("#!/bin/sh\nprintf '%s\\n' \"$WEFT_SUBMIT_SCRIPTS\" >\""+checked+"\"\nfor script in $WEFT_SUBMIT_SCRIPTS; do cat \"$script\" >>\""+checked+"\"; done\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			command := "uv run --no-project --python 3.12 python -B \"" + tc.variable + "/historical.py\""
			var out bytes.Buffer
			err := runPreSubmitChecks(&out, []config.SubmitHookConfig{{ID: "payload-check", Command: []string{stub}, Match: []string{"*.py"}}}, dir, command, "proj", nil, nil, submitHookPayloadContext{declarations: []runPayloadDeclaration{{Name: "historical.py", Path: source}}})
			if err != nil {
				t.Fatal(err)
			}
			checkedSource, err := os.ReadFile(checked)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(checkedSource), "historical.py") || !strings.Contains(string(checkedSource), "captured source") || !strings.Contains(out.String(), "passed") {
				t.Fatalf("hook did not receive/check captured source: checked=%q output=%q", checkedSource, out.String())
			}
		})
	}
}

func TestSubmitHookReportsMissingPayloadEntrypoint(t *testing.T) {
	dir := t.TempDir()
	command := `python "$WEFT_PAYLOAD_DIR/missing.py"`
	err := runPreSubmitChecks(&bytes.Buffer{}, nil, dir, command, "proj", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "missing.py") || !strings.Contains(err.Error(), "no matching --payload") {
		t.Fatalf("missing payload result = %v", err)
	}
}

func TestStandaloneNoProjectSkipsProjectTyHook(t *testing.T) {
	for _, tc := range []struct {
		name    string
		command string
		source  string
		reason  string
	}{
		{name: "uv no-project", command: "uv run --no-project --with torch python -B standalone.py", source: "print('ok')\n", reason: "standalone uv command environment is not supported"},
		{name: "PEP 723 after shebang", command: "python standalone.py", source: "#!/usr/bin/env python3\n# /// script\n# requires-python = \">=3.12\"\n# ///\nprint('ok')\n", reason: "PEP 723 standalone script environment is not supported"},
		{name: "uv global no-project", command: "uv --no-project run --with torch python standalone.py", source: "print('ok')\n", reason: "standalone uv command environment is not supported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			script := filepath.Join(dir, "standalone.py")
			if err := os.WriteFile(script, []byte(tc.source), 0o644); err != nil {
				t.Fatal(err)
			}
			tyMarker := filepath.Join(dir, "ty-ran")
			ruffMarker := filepath.Join(dir, "ruff-ran")
			tyStub := filepath.Join(dir, "ty.sh")
			ruffStub := filepath.Join(dir, "ruff.sh")
			if err := os.WriteFile(tyStub, []byte("#!/bin/sh\ntouch \""+tyMarker+"\"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(ruffStub, []byte("#!/bin/sh\ntouch \""+ruffMarker+"\"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			err := runSubmitHooks(&out, []config.SubmitHookConfig{{ID: "python-ruff", Command: []string{ruffStub}, Match: []string{"*.py"}}, {ID: "python-ty", Command: []string{tyStub}, Match: []string{"*.py"}}}, dir, tc.command, "proj", []string{"standalone.py"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(tyMarker); !os.IsNotExist(err) {
				t.Fatalf("project ty hook ran in standalone environment (stat err %v)", err)
			}
			if _, err := os.Stat(ruffMarker); err != nil {
				t.Fatalf("ruff hook did not run for standalone source: %v", err)
			}
			if !strings.Contains(out.String(), "skipped") || !strings.Contains(out.String(), tc.reason) {
				t.Fatalf("missing explicit ty skip reason: %q", out.String())
			}
		})
	}
}

func TestSnapshotPreflightIgnoresExistingRedirectTargets(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte("output/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "output", "log.txt")
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("previous run"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{
		"python train.py > output/log.txt",
		"python train.py >> output/log.txt",
		"python train.py 2> output/log.txt",
		"python train.py 2>> output/log.txt",
		"python train.py &> output/log.txt",
		"python train.py 2>output/log.txt",
	} {
		if err := runSnapshotPreflight(&bytes.Buffer{}, dir, command, nil, nil); err != nil {
			t.Errorf("%q refused existing redirected output: %v", command, err)
		}
	}
}

func TestSnapshotPreflightAllowsPathsUnderDeclaredDirectoryInputs(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte("data/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"data/conllu/train.conllu", "data/conllu-extra/other.conllu"} {
		path := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var out bytes.Buffer
	if err := runSnapshotPreflight(&out, dir, "cat data/conllu/train.conllu", []string{"local:data/conllu/"}, nil); err != nil {
		t.Fatalf("descendant of declared local directory input refused: %v", err)
	}
	if err := runSnapshotPreflight(&out, dir, "cat data/conllu/train.conllu", nil, []string{"data/conllu/:v1"}); err != nil {
		t.Fatalf("descendant of declared directory need refused: %v", err)
	}
	if err := runSnapshotPreflight(&out, dir, "cat data/conllu-extra/other.conllu", []string{"local:data/conllu/"}, nil); err == nil {
		t.Fatal("path with only a string-prefix match was treated as declared")
	}
}
