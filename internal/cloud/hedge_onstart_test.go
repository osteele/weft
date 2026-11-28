package cloud

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestHedgeOnStartDeadlineStopsStalledStartupAndHandsOffAdmission(t *testing.T) {
	for _, scenario := range []string{"expired", "warming", "admitted", "ordinary"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			ready := filepath.Join(dir, "ready")
			destroyed := filepath.Join(dir, "destroyed")
			stopped := filepath.Join(dir, "stopped")
			deadline := time.Now().Unix() - 1
			if scenario == "warming" || scenario == "admitted" {
				deadline = time.Now().Unix() + 2
			}
			script := fmt.Sprintf("_weft_self_destroy() { printf destroy > %q; }\nkill() { printf stop > %q; }\n", destroyed, stopped)
			script += strings.ReplaceAll(onStartDeadlineWatchdog, AgentReadyFile, ready)
			if scenario == "admitted" {
				script += fmt.Sprintf("touch %q\n", ready)
			}
			script += "wait\n"
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", "-c", script)
			cmd.Env = os.Environ()
			if scenario != "ordinary" {
				cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%d", SpeculativeDeadlineEnvVar, deadline))
			} else {
				cmd.Env = append(cmd.Env, SpeculativeDeadlineEnvVar+"=")
			}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("OnStart watchdog: %v\n%s", err, out)
			}
			wantStop := scenario == "expired" || scenario == "warming"
			for _, path := range []string{destroyed, stopped} {
				_, err := os.Stat(path)
				if err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
				if (err == nil) != wantStop {
					t.Fatalf("deadline action %s present=%v, want %v", filepath.Base(path), err == nil, wantStop)
				}
			}
		})
	}
}
