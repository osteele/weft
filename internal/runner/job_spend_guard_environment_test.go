package runner

import (
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/commandintent"
	"github.com/osteele/weft/internal/dataloc"
)

func TestJobSpendGuardPreservesScriptOwnedEnvironment(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "stage.py"), "# /// script\n# dependencies = ['torch==2.6.0']\n# ///\nprint('must not execute in preflight')\n")
	for _, inner := range []string{"", commandintent.RentalGPUCapacityGuard, commandintent.RentalAllocationCheckpointProtocolGuard + commandintent.RentalGPUCapacityGuard} {
		command := commandintent.JobSpendProtocolGuard + inner + "uv run stage.py"
		if script := dataloc.DirectUVRunPEP723Script(dir, command); script != "stage.py" {
			t.Fatalf("capped command lost script ownership: %q", script)
		}
		if reason := SetupSkipReason("uv sync", dir, command, nil); reason == "" {
			t.Fatal("capped script-owned command would run project environment setup")
		}
		invocation := dataloc.ParseUVRunScriptInvocation(command)
		if invocation == nil || invocation.Script != "stage.py" {
			t.Fatalf("capped command lost the script interpreter preflight: %+v", invocation)
		}
	}
}
