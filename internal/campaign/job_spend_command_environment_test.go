package campaign

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/runner"
)

func TestCappedAgentJobRetainsScriptEnvironmentOwnership(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "stage.py"), []byte("# /// script\n# dependencies = ['torch==2.6.0']\n# ///\nprint('never executed during admission')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	capCents := 8300
	job := &db.Job{ID: 991, Command: "uv run stage.py", WorkingDir: dir, GPUClass: "nvidia", CLIResourceOverrides: &db.CLIResourceOverrides{MaxSpendCents: &capCents}}
	agentJob := newAgentJob(job, dir)
	if script := dataloc.DirectUVRunPEP723Script(dir, agentJob.Command); script != "stage.py" {
		t.Fatalf("actual capped dispatch changed script environment ownership: %q", script)
	}
	if reason := runner.SetupSkipReason("uv sync", dir, agentJob.Command, nil); reason == "" {
		t.Fatal("actual capped dispatch would install the project environment for an inline script")
	}
	invocation := dataloc.ParseUVRunScriptInvocation(agentJob.Command)
	if invocation == nil || invocation.Script != "stage.py" {
		t.Fatalf("actual capped dispatch lost interpreter preflight: %+v", invocation)
	}
}
