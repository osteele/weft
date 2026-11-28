package runner

import (
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/commandintent"
	"github.com/osteele/weft/internal/dataloc"
)

func TestCheckpointGuardsPreserveScriptEnvironment(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "stage.py"), "# /// script\n# dependencies = ['torch==2.6.0']\n# ///\nprint('must not execute in preflight')\n")
	for _, guard := range []string{
		"test \"${WEFT_ALLOCATION_CHECKPOINT_PROTOCOL:-}\" = 1 || { echo 'weft: allocation checkpoint requires a supporting rental agent' >&2; exit 125; }; ",
		"test \"${WEFT_ALLOCATION_CHECKPOINT_ADMITTED:-}\" = 1 || { echo 'weft: main requires exact allocation checkpoint admission' >&2; exit 125; }; ",
	} {
		command := commandintent.RentalGPUCapacityGuard + guard + "uv run stage.py"
		if got := dataloc.DirectUVRunPEP723Script(dir, command); got != "stage.py" {
			t.Fatalf("guard changed script ownership: %q", got)
		}
		if reason := SetupSkipReason("uv sync", dir, command, nil); reason == "" {
			t.Fatal("guard caused project environment setup for a script-owned environment")
		}
		invocation := dataloc.ParseUVRunScriptInvocation(command)
		if invocation == nil || invocation.Script != "stage.py" {
			t.Fatalf("guard lost script interpreter probe: %+v", invocation)
		}
	}
}
