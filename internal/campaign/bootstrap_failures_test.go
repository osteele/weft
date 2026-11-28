package campaign

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBootstrapFailureStopsWorkAndPublishesFailure(t *testing.T) {
	for _, tc := range []struct {
		name, step string
		code       int
	}{
		{"source_success", "source", 0}, {"copy_failure", "copy", 17}, {"extract_failure", "tar", 18},
		{"helper_success", "helper", 0}, {"helper_failure", "helper", 19},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			stages, progressed := filepath.Join(dir, "stages"), filepath.Join(dir, "progressed")
			script := GenerateBootstrapScript(BootstrapManifest{DBInstanceID: 99, Sources: []SourceMapping{{R2Key: "source.tar.gz", RemoteDir: filepath.Join(dir, "source")}}})
			prefix := script[:strings.Index(script, "# Install agent binary")]
			if tc.step == "helper" {
				script = prefix + "ensure_hf_download_tool\n"
			} else {
				start := strings.Index(script, "# Extract source to ")
				end := strings.Index(script, `_weft_mark_stage 99 "starting_jobs"`)
				script = prefix + script[start:end]
			}
			script = strings.ReplaceAll(script, "/workspace", filepath.Join(dir, "workspace"))
			script = strings.ReplaceAll(script, "/tmp/src.tar.gz", filepath.Join(dir, "src.tar.gz"))
			script += fmt.Sprintf("touch %q\n", progressed)
			copyCode, tarCode, uvCode := 0, 0, 0
			switch tc.step {
			case "copy":
				copyCode = tc.code
			case "tar":
				tarCode = tc.code
			case "helper":
				uvCode = tc.code
			}
			// The fixture uv mirrors the real one for this stage: `tool install`
			// carries the injected exit code, and a successful install leaves
			// the HF CLI in a tool bin directory that `uv tool dir --bin`
			// reports — ensure_hf_download_tool requires a reachable route.
			toolBin := filepath.Join(dir, "uv-tool-bin")
			if err := os.MkdirAll(toolBin, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(toolBin, "hf"), []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			// The system interpreter boundary is pinned: huggingface_hub is
			// not importable here on any host, so the helper stage always
			// exercises the uv install route this case is about.
			realPython, err := exec.LookPath("python3")
			if err != nil {
				t.Fatal(err)
			}
			stubs := map[string]string{
				"rclone": fmt.Sprintf("#!/bin/sh\ncase $1 in\nrcat) cat >>\"$STAGES\";;\ncopyto) case $3 in */src.tar.gz) exit %d;; esac;;\nesac\n", copyCode),
				"tar":    fmt.Sprintf("#!/bin/sh\nexit %d\n", tarCode),
				"python3": "#!/bin/sh\n" +
					"if [ \"$1\" = -c ] && [ \"$2\" = \"import huggingface_hub\" ]; then\n" +
					"  echo \"ModuleNotFoundError: No module named 'huggingface_hub'\" >&2\n" +
					"  exit 1\n" +
					"fi\n" +
					"exec " + realPython + " \"$@\"\n",
				"uv": fmt.Sprintf(`#!/bin/sh
case "$1 $2" in
  "tool install") exit %d ;;
  "tool dir") printf '%%s\n' "%s" ;;
  *) exit 64 ;;
esac
`, uvCode, toolBin),
				"timeout": "#!/bin/sh\nshift\nshift\nexec \"$@\"\n",
			}
			for name, body := range stubs {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0700); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", "-c", script)
			cmd.Env = []string{"PATH=" + dir + ":/usr/bin:/bin", "HOME=" + dir, "R2_BUCKET=test", "STAGES=" + stages, "WEFT_TRACE_FILE=" + filepath.Join(dir, "trace.jsonl")}
			output, err := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatalf("bootstrap exceeded bound: %v\n%s", ctx.Err(), output)
			}
			if tc.code == 0 {
				if err != nil {
					t.Fatalf("positive control failed: %v\n%s", err, output)
				}
				if _, err := os.Stat(progressed); err != nil {
					t.Fatalf("positive control did not continue: %v", err)
				}
				return
			}
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != tc.code {
				t.Fatalf("exit = %v, want %d\n%s", err, tc.code, output)
			}
			if _, err := os.Stat(progressed); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("bootstrap progressed after failure: %v", err)
			}
			body, err := os.ReadFile(stages)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(body), fmt.Sprintf("failed:%d", tc.code)) {
				t.Fatalf("failure stage missing: %s\n%s", body, output)
			}
			if strings.Contains(string(body), "sources_extracted") {
				t.Fatalf("failed bootstrap published sources_extracted: %s", body)
			}
		})
	}
}
