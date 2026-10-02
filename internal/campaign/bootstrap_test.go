package campaign

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/runpod"
	"github.com/osteele/weft/internal/vastai"
)

func TestBootstrapMaterializesSourceBlobsBeforeStartingAgent(t *testing.T) {
	script := GenerateBootstrapScript(BootstrapManifest{
		AgentR2Key: "agents/v2/linux-amd64",
		Sources: []SourceMapping{{
			R2Key: "sources/source.tar.gz", RemoteDir: "/workspace/project",
			Blobs: []dataplane.SourceBlob{{
				R2Key: "assets/abc123", RelPath: "data/training.pkl", SHA256: strings.Repeat("a", 64),
			}},
		}},
	})
	batchCopy := `rclone copy "r2:$R2_BUCKET" "$_blob_stage" --files-from "$_blob_stage/files-from.txt"`
	if !strings.Contains(script, batchCopy) {
		t.Fatalf("bootstrap missing batch blob copy %q:\n%s", batchCopy, script)
	}
	if !strings.Contains(script, `_blob_stage=$(mktemp -d "/workspace/project/.weft-blobs.XXXXXX")`) {
		t.Fatalf("bootstrap missing staging directory under remote dir:\n%s", script)
	}
	if !strings.Contains(script, `trap 'rm -rf "${_blob_stage:-}"' EXIT`) {
		t.Fatalf("bootstrap missing EXIT trap for staging cleanup:\n%s", script)
	}
	if !strings.Contains(script, "trap - EXIT") {
		t.Fatalf("bootstrap missing EXIT trap clearing:\n%s", script)
	}
	if !strings.Contains(script, "assets/abc123") {
		t.Fatalf("bootstrap missing blob key:\n%s", script)
	}
	if !strings.Contains(script, "\"$_action\" \"$_blob_stage/$_blob_key\" \"$_target\"") {
		t.Fatalf("bootstrap missing blob placement loop:\n%s", script)
	}
	if !strings.Contains(script, "mv\tassets/abc123\t/workspace/project/data/training.pkl") {
		t.Fatalf("bootstrap missing mv target path:\n%s", script)
	}
	if !strings.Contains(script, `sha256sum -c -`) {
		t.Fatalf("bootstrap missing blob SHA-256 verification:\n%s", script)
	}
	// Fallback per-blob download must be present
	if !strings.Contains(script, `rclone copyto "r2:$R2_BUCKET/$_blob_key" "$_blob_stage/$_blob_key"`) {
		t.Fatalf("bootstrap missing fallback blob download:\n%s", script)
	}
	copyAt := strings.Index(script, batchCopy)
	startAt := strings.LastIndex(script, "weft-agent run-instance")
	if copyAt < 0 || startAt < 0 || copyAt > startAt {
		t.Fatalf("blob materialization must precede agent start (copy=%d start=%d)", copyAt, startAt)
	}
}

func TestBootstrapBatchesMultipleSourceBlobsAndDeduplicatesKeys(t *testing.T) {
	hashA := strings.Repeat("a", 64)
	hashB := strings.Repeat("b", 64)
	script := GenerateBootstrapScript(BootstrapManifest{
		AgentR2Key: "agents/v2/linux-amd64",
		Sources: []SourceMapping{{
			R2Key: "sources/source.tar.gz", RemoteDir: "/workspace/project",
			Blobs: []dataplane.SourceBlob{
				{R2Key: "assets/blob1", RelPath: "data/file1.bin", SHA256: hashA},
				{R2Key: "assets/blob1", RelPath: "data/file1_copy.bin", SHA256: hashA},
				{R2Key: "assets/blob2", RelPath: "data/file2.bin", SHA256: hashB},
			},
		}},
	})

	// Check files-from list contains unique keys
	filesFromSection := script[strings.Index(script, "files-from.txt"):strings.Index(script, "if ! rclone copy")]
	if strings.Count(filesFromSection, "assets/blob1") != 1 {
		t.Fatalf("files-from.txt should deduplicate blob keys, got:\n%s", filesFromSection)
	}
	if strings.Count(filesFromSection, "assets/blob2") != 1 {
		t.Fatalf("files-from.txt missing blob2, got:\n%s", filesFromSection)
	}

	// Check placement maps all 3 targets: earlier duplicate uses cp, final uses mv
	if !strings.Contains(script, "cp\tassets/blob1\t/workspace/project/data/file1.bin") {
		t.Fatalf("missing target file1.bin (cp) in script:\n%s", script)
	}
	if !strings.Contains(script, "mv\tassets/blob1\t/workspace/project/data/file1_copy.bin") {
		t.Fatalf("missing target file1_copy.bin (mv) in script:\n%s", script)
	}
	if !strings.Contains(script, "mv\tassets/blob2\t/workspace/project/data/file2.bin") {
		t.Fatalf("missing target file2.bin (mv) in script:\n%s", script)
	}

	// Check sha256sum verifies all 3 targets
	if !strings.Contains(script, fmt.Sprintf("%s  /workspace/project/data/file1.bin", hashA)) {
		t.Fatalf("missing checksum for file1.bin:\n%s", script)
	}
	if !strings.Contains(script, fmt.Sprintf("%s  /workspace/project/data/file1_copy.bin", hashA)) {
		t.Fatalf("missing checksum for file1_copy.bin:\n%s", script)
	}
	if !strings.Contains(script, fmt.Sprintf("%s  /workspace/project/data/file2.bin", hashB)) {
		t.Fatalf("missing checksum for file2.bin:\n%s", script)
	}
}

// TestStageMarkersAreNonFatal asserts every stage-marker write routes through
// _weft_mark_stage (retry + swallow) so a transient rcat failure cannot abort
// the bootstrap. Regression for EXP-021.
func TestStageMarkersAreNonFatal(t *testing.T) {
	script := GenerateBootstrapScript(BootstrapManifest{
		AgentR2Key:   "agent/linux-amd64",
		DBInstanceID: 12345,
		Sources: []SourceMapping{
			{R2Key: "sources/abc.tar.gz", RemoteDir: "/workspace/project"},
		},
	})

	if !strings.Contains(script, "_weft_mark_stage() {") {
		t.Fatalf("expected _weft_mark_stage helper definition in script:\n%s", script)
	}

	// All stage-marker writes must go through the helper.
	if !regexp.MustCompile(`_weft_mark_stage 12345 "agent_installing"`).MatchString(script) {
		t.Errorf("agent_installing marker not routed through _weft_mark_stage helper")
	}
	if !regexp.MustCompile(`_weft_mark_stage 12345 "agent_installed"`).MatchString(script) {
		t.Errorf("agent_installed marker not routed through _weft_mark_stage helper")
	}

	// No raw `echo … | rclone rcat …/bootstrap/…/stage` lines should remain.
	rawMarker := regexp.MustCompile(`echo\s+"[^"]*"\s*\|\s*rclone\s+rcat\s+"r2:[^"]*bootstrap/[0-9]+/stage"`)
	if loc := rawMarker.FindStringIndex(script); loc != nil {
		t.Errorf("found raw rcat stage-marker write (must use _weft_mark_stage):\n  %s",
			script[loc[0]:loc[1]])
	}

	// The helper itself must contain a retry loop and end with `return 0`
	// so a sustained R2 outage still allows the bootstrap to proceed.
	helperStart := strings.Index(script, "_weft_mark_stage() {")
	helperEnd := strings.Index(script[helperStart:], "\n}\n")
	if helperEnd < 0 {
		t.Fatalf("could not locate _weft_mark_stage helper body")
	}
	helper := script[helperStart : helperStart+helperEnd]
	if !strings.Contains(helper, "for _i in") {
		t.Errorf("_weft_mark_stage helper missing retry loop:\n%s", helper)
	}
	if !strings.Contains(helper, "return 0") {
		t.Errorf("_weft_mark_stage helper must swallow failure (return 0):\n%s", helper)
	}
}

// TestFailureTrapUsesStageHelper verifies the ERR trap routes its failure
// marker through the same retrying helper as ordinary stage writes.
func TestFailureTrapUsesStageHelper(t *testing.T) {
	script := GenerateBootstrapScript(BootstrapManifest{
		AgentR2Key:   "agent/linux-amd64",
		DBInstanceID: 99,
	})
	if !strings.Contains(script, `_weft_mark_stage 99 "failed:${_weft_rc}"`) {
		t.Errorf("failure trap does not route through _weft_mark_stage helper:\n%s", script)
	}
}

// assertBashSyntax runs bash -n over the generated script so structural
// regressions in the emitted shell fail in CI rather than on an instance.
func assertBashSyntax(t *testing.T, script string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bootstrap.sh")
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatalf("write script: %v", err)
	}
	out, err := exec.Command("bash", "-n", path).CombinedOutput()
	if err != nil {
		t.Fatalf("bash -n: %v\n%s\nscript:\n%s", err, out, script)
	}
}

const testSelfDestructCmd = "vastai destroy instance 4242 --api-key test-key"

func readyDeadlineManifest(foreground bool) BootstrapManifest {
	return BootstrapManifest{
		AgentR2Key:           "agent/v1/linux-amd64",
		DBInstanceID:         7,
		AgentForeground:      foreground,
		SelfDestructCmd:      testSelfDestructCmd,
		ReadyDeadlineSeconds: 1200,
	}
}

func TestBootstrapReadyDeadlineSubshell(t *testing.T) {
	for _, foreground := range []bool{false, true} {
		script := GenerateBootstrapScript(readyDeadlineManifest(foreground))
		assertBashSyntax(t, script)

		deadlineAt := strings.Index(script, "/tmp/weft-ready-deadline.log")
		if deadlineAt < 0 {
			t.Fatalf("foreground=%v: ready deadline subshell missing:\n%s", foreground, script)
		}
		launchLine := "nohup weft-agent run-instance"
		if foreground {
			launchLine = "exec weft-agent run-instance"
		}
		launchAt := strings.Index(script, launchLine)
		if launchAt < 0 {
			t.Fatalf("foreground=%v: agent launch line %q missing:\n%s", foreground, launchLine, script)
		}
		if deadlineAt > launchAt {
			t.Errorf("foreground=%v: ready deadline must start before the agent launch line", foreground)
		}

		for _, want := range []string{
			"sleep 1200",
			"if [ ! -f /var/run/weft-agent-ready ]; then",
			`_weft_mark_stage 7 "failed:agent-not-ready"`,
			testSelfDestructCmd,
		} {
			if !strings.Contains(script, want) {
				t.Errorf("foreground=%v: script missing %q:\n%s", foreground, want, script)
			}
		}
	}
}

func TestBootstrapNoReadyDeadlineWithoutSelfDestruct(t *testing.T) {
	m := readyDeadlineManifest(false)
	m.SelfDestructCmd = ""
	if script := GenerateBootstrapScript(m); strings.Contains(script, "weft-ready-deadline") {
		t.Errorf("deadline subshell emitted without a self-destruct command:\n%s", script)
	}

	m = readyDeadlineManifest(false)
	m.ReadyDeadlineSeconds = 0
	if script := GenerateBootstrapScript(m); strings.Contains(script, "weft-ready-deadline") {
		t.Errorf("deadline subshell emitted with a zero deadline:\n%s", script)
	}
}

func TestBootstrapDonorModeHasNoReadyDeadline(t *testing.T) {
	m := readyDeadlineManifest(false)
	m.DonorMode = true
	m.DonorID = "9"
	script := GenerateBootstrapScript(m)
	assertBashSyntax(t, script)
	if strings.Contains(script, "weft-ready-deadline") || strings.Contains(script, "weft-agent-ready") {
		t.Errorf("donor script must not carry the agent ready deadline:\n%s", script)
	}
}

func TestBootstrapFailureTrapRunsSelfDestruct(t *testing.T) {
	script := GenerateBootstrapScript(readyDeadlineManifest(false))
	trapLine := `trap '_weft_rc=$?; _weft_mark_stage 7 "failed:${_weft_rc}" >/dev/null 2>&1 || true; _weft_self_destruct >/dev/null 2>&1 || true; exit ${_weft_rc}' ERR`
	if !strings.Contains(script, trapLine) {
		t.Errorf("ERR trap does not destroy the instance after marking the failed stage:\nwant line: %s\nscript:\n%s", trapLine, script)
	}
	if fn := "_weft_self_destruct() {\n" + testSelfDestructCmd + "\n}\n"; !strings.Contains(script, fn) {
		t.Errorf("self-destruct command is not defined as the function the trap calls:\nwant: %s\nscript:\n%s", fn, script)
	}

	// Without a self-destruct command the trap keeps its stage-only shape.
	plain := GenerateBootstrapScript(BootstrapManifest{AgentR2Key: "agent/v1", DBInstanceID: 7})
	if strings.Contains(plain, testSelfDestructCmd) {
		t.Errorf("stage-only trap unexpectedly contains a self-destruct command:\n%s", plain)
	}
	if !strings.Contains(plain, `_weft_mark_stage 7 "failed:${_weft_rc}"`) {
		t.Errorf("stage-only trap lost its stage marker:\n%s", plain)
	}
}

// The ERR trap must install and fire with the providers' real self-destruct
// commands. vast.ai's carries single quotes (its quoted key and curl format);
// spliced into the single-quoted trap body it split the trap into several
// arguments, and `trap` failed with "invalid signal specification", which
// aborts the bootstrap under set -e. `bash -n` cannot see that failure, so
// this executes the trap.
func TestBootstrapERRTrapRunsRealSelfDestructCommand(t *testing.T) {
	t.Setenv("HOME", t.TempDir()) // no real provider key is read
	cases := map[string]struct {
		cmd     string
		env     []string
		wantArg string
	}{
		"vastai": {
			cmd:     (&vastai.CloudClient{}).SelfDestructCmd("12345"),
			env:     []string{"CONTAINER_API_KEY=scoped", "CONTAINER_ID=12345"},
			wantArg: "https://console.vast.ai/api/v0/instances/12345/",
		},
		"runpod": {
			cmd:     (&runpod.CloudClient{}).SelfDestructCmd("pod-1"),
			env:     []string{"RUNPOD_API_KEY=scoped", "RUNPOD_POD_ID=pod-1"},
			wantArg: "pod-1",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			script := GenerateBootstrapScript(BootstrapManifest{
				AgentR2Key: "a", DBInstanceID: 7, SelfDestructCmd: tc.cmd, ReadyDeadlineSeconds: 60,
			})
			start := strings.Index(script, "_weft_self_destruct() {")
			end := strings.Index(script[start:], "' ERR\n")
			if start < 0 || end < 0 {
				t.Fatalf("self-destruct function or ERR trap missing:\n%s", script)
			}
			dir := t.TempDir()
			calls := filepath.Join(dir, "calls")
			for _, tool := range []string{"curl", "runpodctl"} {
				stub := fmt.Sprintf("#!/bin/sh\necho %s \"$@\" >> %q\necho 200\n", tool, calls)
				if err := os.WriteFile(filepath.Join(dir, tool), []byte(stub), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			harness := "set -euo pipefail\n_weft_mark_stage() { :; }\n" +
				script[start:start+end+len("' ERR\n")] + "false\n"
			cmd := exec.Command("bash", "-c", harness)
			cmd.Env = append([]string{"PATH=" + dir + ":/usr/bin:/bin", "HOME=" + dir}, tc.env...)
			out, err := cmd.CombinedOutput()
			if strings.Contains(string(out), "invalid signal") {
				t.Fatalf("trap failed to install:\n%s", out)
			}
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
				t.Fatalf("exit = %v, want the original failure code 1\n%s", err, out)
			}
			got, _ := os.ReadFile(calls)
			if !strings.Contains(string(got), tc.wantArg) {
				t.Fatalf("self-destruct calls = %q, want one naming %q", got, tc.wantArg)
			}
		})
	}
}

// A ready file left by a previous boot of the same container would satisfy
// the deadline before the new agent started.
func TestBootstrapReadyDeadlineClearsStaleReadyFile(t *testing.T) {
	script := GenerateBootstrapScript(readyDeadlineManifest(false))
	rmAt := strings.Index(script, "rm -f "+cloud.AgentReadyFile)
	sleepAt := strings.Index(script, "(\n  sleep ")
	if rmAt < 0 || sleepAt < 0 || rmAt > sleepAt {
		t.Fatalf("stale ready file not removed before the deadline is armed (rm=%d sleep=%d):\n%s", rmAt, sleepAt, script)
	}
}
