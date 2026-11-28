package campaign

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

func TestBootstrapRequiresExactStartupAcceptance(t *testing.T) {
	for _, provider := range []cloud.Provider{cloud.ProviderVastai, cloud.ProviderRunpod} {
		for _, mode := range []string{"accepted", "delayed", "absent", "unknown", "malformed", "wrong-instance", "missing-identity", "missing-timeout"} {
			t.Run(string(provider)+"/"+mode, func(t *testing.T) {
				dir := t.TempDir()
				stubs := map[string]string{
					"timeout": `#!/bin/bash
[ "$1" = --kill-after=5s ] || exit 99
case "$2" in [1-9]s|[12][0-9]s) ;; *) exit 99 ;; esac
shift 2
exec "$@"
`,
					"rclone": `#!/bin/bash
case "$MODE" in
  accepted) echo "$EXPECTED";;
  delayed) if [ ! -f "$RETRIED" ]; then echo retry > "$RETRIED"; exit 4; fi; echo "$EXPECTED";;
  absent) exit 4;;
  unknown) echo 'injected observation error' >&2; exit 1;;
  malformed) echo '{}';;
  wrong-instance) echo 'vastai:someone-else';;
  *) exit 1;;
esac
`,
				}
				if mode == "missing-timeout" {
					delete(stubs, "timeout")
				}
				for name, content := range stubs {
					if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o700); err != nil {
						t.Fatal(err)
					}
				}
				script := GenerateBootstrapScript(BootstrapManifest{
					DBInstanceID: 42, AdmissionProvider: provider, ReadyDeadlineSeconds: 10, AgentR2Key: "agent/test", SelfDestructCmd: "echo test-destroy",
				})
				start := strings.Index(script, "_weft_admission_fail() {")
				end := strings.Index(script, "ensure_hf_download_tool() {")
				install := strings.Index(script, "# Install agent binary")
				if start < 0 || end <= start || install <= end {
					t.Fatal("admission gate must precede asset installation and agent startup")
				}
				// Unsetting Bash's SECONDS removes its wall-clock behavior; the
				// subsequent assignment is an ordinary variable. This keeps the
				// generated admission fragment byte-for-byte intact while its
				// deadline advances only through the virtual sleep below.
				harness := `set -euo pipefail
unset SECONDS
SECONDS=0
_weft_mark_stage() { echo "$2" >> "$MARKERS"; }
_weft_self_destruct() { echo destroyed >> "$MARKERS"; }
sleep() { SECONDS=$((SECONDS + $1)); }
` + cloud.StartupTraceShellHelpers() + "\n" + script[start:end] + "echo WORK_STARTED\n"
				// The generated deadline is exercised with the virtual clock;
				// this wall-clock bound only contains a stuck test subprocess.
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "bash", "-c", harness)
				cmd.Env = []string{"PATH=" + dir, "R2_BUCKET=test", "MODE=" + mode,
					"EXPECTED=" + string(provider) + ":runtime-id", "MARKERS=" + filepath.Join(dir, "markers"), "RETRIED=" + filepath.Join(dir, "retried")}
				if mode != "missing-identity" {
					cmd.Env = append(cmd.Env, "CONTAINER_ID=runtime-id", "RUNPOD_POD_ID=runtime-id")
				}
				out, err := cmd.CombinedOutput()
				if ctx.Err() != nil {
					t.Fatalf("admission did not finish: %v\n%s", ctx.Err(), out)
				}
				markers, readErr := os.ReadFile(filepath.Join(dir, "markers"))
				if readErr != nil {
					t.Fatal(readErr)
				}
				accepted := mode == "accepted" || mode == "delayed"
				if accepted {
					if err != nil || !strings.Contains(string(out), "WORK_STARTED") || strings.Contains(string(markers), "destroyed") {
						t.Fatalf("matching admission failed: %v\n%s\n%s", err, out, markers)
					}
					return
				}
				if err == nil || strings.Contains(string(out), "WORK_STARTED") || !strings.Contains(string(markers), "destroyed") {
					t.Fatalf("unaccepted instance started work or escaped cleanup: %v\n%s\n%s", err, out, markers)
				}
				want := "failed:launch-admission-timeout"
				switch mode {
				case "malformed", "wrong-instance":
					want = "failed:launch-admission-identity-mismatch"
				case "missing-identity":
					want = "failed:launch-admission-identity-missing"
				case "missing-timeout":
					want = "failed:launch-admission-timeout-tool-missing"
				}
				if !strings.Contains(string(markers), want) {
					t.Fatalf("markers = %s, want %s", markers, want)
				}
			})
		}
	}
}
